//! Writes: the commands a deployment mounts and how a write is authorized.

use super::registry::{RegistryFull, Writer};
use super::*;
use mutation_api::{CatchUp, MutationBatchError};
use sync_protocol::mutation::{MutationBatchResponse, MutationOutcomeCode};
use sync_protocol::MAX_MUTATION_BATCH_SIZE;
use sync_types::MutationId;

/// The commands one deployment mounts: which collection maps to which
/// registered command, and which operations that command may be asked for here.
///
/// Built from the deployment's configuration, never from a request. A signed
/// capability is intersected with it, so it is the ceiling of what a grant can
/// reach.
#[derive(Debug, Clone, Default)]
pub struct MountedCommands {
    pub(super) by_collection: BTreeMap<String, (String, BTreeSet<CommandOperation>)>,
}

impl MountedCommands {
    /// Mounts one collection's command. An empty operation set mounts nothing,
    /// because a command that admits no operation authorizes no request.
    pub fn mount(
        &mut self,
        collection: impl Into<String>,
        command_name: impl Into<String>,
        operations: BTreeSet<CommandOperation>,
    ) {
        if operations.is_empty() {
            return;
        }
        self.by_collection
            .insert(collection.into(), (command_name.into(), operations));
    }

    /// The startup contract's rendering: `collection:op+op,collection:op`,
    /// in collection order, so an operator can read what is mounted and under
    /// which capability without parsing the manifest again.
    pub fn contract_value(&self) -> String {
        self.by_collection
            .iter()
            .map(|(collection, (_, operations))| {
                format!(
                    "{collection}:{}",
                    operations
                        .iter()
                        .map(|operation| operation.as_str())
                        .collect::<Vec<_>>()
                        .join("+")
                )
            })
            .collect::<Vec<_>>()
            .join(",")
    }

    /// What one signed capability may execute here: the intersection of what it
    /// grants and what this deployment mounts.
    pub(super) fn narrow(&self, granted: &GrantCommandCapabilities) -> CommandCapability {
        CommandCapability::new(self.by_collection.iter().map(
            |(collection, (command_name, mounted))| {
                let operations = mounted
                    .iter()
                    .copied()
                    .filter(|operation| {
                        grant_operation(*operation)
                            .is_some_and(|operation| granted.permits(collection, operation))
                    })
                    .collect::<BTreeSet<_>>();
                (command_name.clone(), operations)
            },
        ))
    }
}

/// The grant vocabulary's spelling of one execution operation. The enums stay
/// separate so a signed wire claim cannot be used as an execution verdict.
pub(super) const fn grant_operation(operation: CommandOperation) -> Option<GrantCommandOperation> {
    match operation {
        CommandOperation::Insert => Some(GrantCommandOperation::Insert),
        CommandOperation::Update => Some(GrantCommandOperation::Update),
        CommandOperation::Delete => Some(GrantCommandOperation::Delete),
        CommandOperation::CatchUp => None,
    }
}

/// Which of the two routes a request came in on, and so what it may run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MutationSurface {
    /// The commands the credential may execute here.
    Writes,
    /// The catch-up command alone, which writes no row, for any credential
    /// that reads.
    CatchUp,
}

/// How this process turns a presented credential into command capability.
///
/// Read authorization says nothing about writing; this says what, if anything,
/// the same credential may write.
pub enum MutationCommandPolicy {
    /// Every credential this process authenticates carries this capability.
    ///
    /// Pairs only with [`LocalCredentialPolicy::DevelopmentSharedBearer`]: one
    /// shared secret cannot express two writers. A deployment that
    /// authenticates several principals must use `SignedGrant`.
    SharedBearer(CommandCapability),
    /// The signed capability the presented grant carried, narrowed by what this
    /// deployment mounts.
    SignedGrant(MountedCommands),
}

impl fmt::Debug for MutationCommandPolicy {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SharedBearer(capability) => formatter
                .debug_tuple("SharedBearer")
                .field(capability)
                .finish(),
            Self::SignedGrant(mounted) => {
                formatter.debug_tuple("SignedGrant").field(mounted).finish()
            }
        }
    }
}

impl MutationCommandPolicy {
    /// The capability this credential holds here, or the refusal.
    ///
    /// `NotFound` rather than `Forbidden`: a principal that holds no write
    /// capability must not be able to tell that a write surface exists at all.
    pub(super) fn capability_for(
        &self,
        credential: &ResolvedCredential,
    ) -> Result<CommandCapability, MutationHttpError> {
        let capability = match self {
            Self::SharedBearer(capability) => capability.clone(),
            Self::SignedGrant(mounted) => mounted.narrow(&credential.commands),
        };
        if capability.is_empty() {
            return Err(MutationHttpError::NotFound);
        }
        Ok(capability)
    }
}

impl LocalBackend {
    /// Hands the change stream the receipts the mutation route writes. Called
    /// once, when the route is mounted.
    pub(crate) fn enable_mutations(
        &self,
        support: Arc<LocalMutationSupport>,
    ) -> Result<(), LocalMutationError> {
        self.inner
            .mutations
            .set(support)
            .map_err(|_| LocalMutationError::AlreadyEnabled)
    }

    /// Whether this bearer may reach the write surface at all, for
    /// `mutation-http`'s admission gate.
    ///
    /// It resolves the credential and the capability and discards both: the
    /// answer is whether the route exists for this caller, and nothing about
    /// the request it was going to make has been read yet.
    pub(crate) fn admits_mutations(
        &self,
        surface: MutationSurface,
        bearer: &str,
    ) -> Result<(), MutationHttpError> {
        self.resolve_command_capability(surface, bearer).map(|_| ())
    }

    /// The credential's capability here, or the refusal, without touching a
    /// request. Both callers below go through this, so the admission gate and
    /// the execution gate cannot disagree about who holds what.
    pub(super) fn resolve_command_capability(
        &self,
        surface: MutationSurface,
        bearer: &str,
    ) -> Result<(ResolvedCredential, CommandCapability), MutationHttpError> {
        let credential = self
            .inner
            .credential
            .resolve(bearer, self.serving().generation())
            .map_err(|error| match error {
                BootstrapHttpError::Unavailable => MutationHttpError::Unavailable,
                _ => MutationHttpError::Unauthorized,
            })?;
        if self
            .inner
            .plans
            .revoked_subjects
            .covers(&credential.grantee)
        {
            return Err(MutationHttpError::PlanEnded);
        }
        let capability = match surface {
            MutationSurface::Writes => self.inner.command_policy.capability_for(&credential)?,
            MutationSurface::CatchUp => CatchUp::capability(),
        };
        Ok((credential, capability))
    }

    /// Authorizes one mutation batch the way bootstrap authorizes a plan and
    /// a change poll is authorized: the bearer names the principal, the
    /// policy supplies the scope, and the scope token binds the request to a
    /// plan this process granted to the same client instance and device.
    ///
    /// The caller holds the shared fence lock across this and the execution
    /// it authorizes, so a batch authorized under a generation commits before
    /// any fence of that generation reads its head.
    pub(crate) fn authorize_mutation(
        &self,
        surface: MutationSurface,
        bearer: &str,
        request: &MutationBatchRequest,
    ) -> Result<(MutationAuthorization, RegisteringWriter), MutationHttpError> {
        let serving = self.serving();
        if serving.artifact() == ARTIFACT_RETIRED {
            return Err(MutationHttpError::Unavailable);
        }
        let (credential, capability) = self.resolve_command_capability(surface, bearer)?;
        let scope = match &self.inner.tenants {
            Some(_) => serving
                .policy
                .scope_for(credential.principal())
                .map_err(|_| MutationHttpError::Forbidden)?,
            None => serving.policy.scope(),
        };
        if self.inner.tenants.is_none() && scope.scope_hash() != serving.built_scope.scope_hash() {
            return Err(MutationHttpError::Forbidden);
        }
        let now = now_unix_micros().map_err(|_| MutationHttpError::Unavailable)?;
        let plan_id = self.inner.plans.authorize_write(
            &request.authorization_scope_token,
            &request.client_instance_id,
            &request.device_id,
            &scope,
            now,
        )?;
        let authorization = MutationAuthorization::new(
            self.inner.source_id.clone(),
            &self.inner.activated,
            request.authorization_scope_token.clone(),
            scope,
            capability,
        )
        .map_err(|_| MutationHttpError::Unavailable)?;
        let writer = Writer::new(&plan_id, &request.client_instance_id, &request.device_id);
        Ok((authorization, RegisteringWriter(writer)))
    }

    pub(crate) fn register_writes(
        &self,
        writer: RegisteringWriter,
        request: &MutationBatchRequest,
    ) -> Result<RegisteredWrites, MutationHttpError> {
        if request.mutations.len() > MAX_MUTATION_BATCH_SIZE {
            return Err(MutationHttpError::InvalidRequest);
        }
        let ids = request
            .mutations
            .iter()
            .map(|mutation| MutationId::new(mutation.mutation_id.clone()))
            .collect::<Result<BTreeSet<_>, _>>()
            .map_err(|_| MutationHttpError::InvalidRequest)?;
        let writer = writer.0;
        let added = self
            .inner
            .writes
            .register(&writer, &ids, std::time::Instant::now())
            .map_err(|RegistryFull| MutationHttpError::Unavailable)?;
        Ok(RegisteredWrites { writer, added })
    }

    pub(crate) fn settle_writes(
        &self,
        registered: RegisteredWrites,
        executed: &Result<MutationBatchResponse, MutationBatchError>,
    ) {
        let RegisteredWrites { writer, added } = registered;
        match executed {
            Ok(response) => {
                let refused = response
                    .outcomes
                    .iter()
                    .filter(|outcome| {
                        !matches!(
                            MutationOutcomeCode::try_from(outcome.code),
                            Ok(MutationOutcomeCode::AcceptedAwaitingCanonicalEcho
                                | MutationOutcomeCode::AlreadyAcceptedAwaitingCanonicalEcho
                                | MutationOutcomeCode::AlreadyCanonical)
                        )
                    })
                    .filter_map(|outcome| MutationId::new(outcome.mutation_id.clone()).ok())
                    .collect::<Vec<_>>();
                self.inner.writes.forget(&writer, &refused);
            }
            Err(
                MutationBatchError::UnsupportedProtocol
                | MutationBatchError::InvalidRequest
                | MutationBatchError::InvalidAuthorization,
            ) => self.inner.writes.forget(&writer, &added),
            Err(_) => {}
        }
    }

    pub(super) fn forget_acknowledged(
        &self,
        incoming: &IncomingChangeRequest,
        acknowledged: &[String],
    ) {
        if acknowledged.is_empty() {
            return;
        }
        self.inner
            .writes
            .forget_acknowledged(&writer_of(incoming), acknowledged);
    }

    pub(super) fn registers_writes(&self, request: &change_api::ChangeBatchRequest) -> bool {
        self.inner.mutations.get().is_some()
            && request.stream
            && request.through_cursor_inclusive.is_none()
    }

    pub(crate) fn server_time_unix_micros(&self) -> Result<u64, MutationHttpError> {
        now_unix_micros()
            .ok()
            .and_then(|micros| u64::try_from(micros).ok())
            .ok_or(MutationHttpError::Unavailable)
    }

    /// The durable-receipt proof for the pending ids one poll carries.
    /// Without mutation support the proof is empty, which makes a request
    /// carrying pending ids fail closed rather than acknowledge nothing.
    pub(super) async fn resolve_acknowledgements(
        &self,
        incoming: &IncomingChangeRequest,
        scope: &AuthorizedScope,
        registered: bool,
    ) -> Result<ResolvedMutationAcknowledgements, ChangeBatchError> {
        let Some(support) = self.inner.mutations.get() else {
            return Ok(ResolvedMutationAcknowledgements::default());
        };
        let mut requested = incoming.pending_mutation_ids().clone();
        if registered {
            requested.extend(
                self.inner
                    .writes
                    .registered(&writer_of(incoming), std::time::Instant::now()),
            );
        }
        if requested.is_empty() {
            return Ok(ResolvedMutationAcknowledgements::default());
        }
        let support = Arc::clone(support);
        let inner = Arc::clone(&self.inner);
        // The plan's own scope, which is the generation its receipts were
        // written under even after a fence has moved the deployment on.
        let scope = scope.clone();
        let device_id = incoming.device_id().to_owned();
        tokio::task::spawn_blocking(move || {
            support.with_client(|client| {
                mutation_api::resolve_acknowledgements(
                    client,
                    &inner.source_id,
                    inner.activated.source_epoch(),
                    &scope,
                    &device_id,
                    &requested,
                )
            })
        })
        .await
        .map_err(|_| ChangeBatchError::Log(LogError::PostgresUnavailable))?
        .map_err(|error| match error {
            mutation_api::MutationBatchError::AcknowledgementResolution(_) => {
                ChangeBatchError::Log(LogError::PostgresUnavailable)
            }
            _ => ChangeBatchError::InvalidMutationAcknowledgementProof,
        })
    }
}

pub(crate) struct RegisteringWriter(Writer);

pub(crate) struct RegisteredWrites {
    writer: Writer,
    added: BTreeSet<MutationId>,
}

fn writer_of(incoming: &IncomingChangeRequest) -> Writer {
    Writer::new(
        incoming.request().plan_id.as_str(),
        incoming.client_instance_id(),
        incoming.device_id(),
    )
}
