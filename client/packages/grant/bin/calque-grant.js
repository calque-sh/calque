#!/usr/bin/env node
import { readFileSync } from "node:fs";
import process from "node:process";
import { run } from "../dist/cli.js";

process.exitCode = run(process.argv.slice(2), {
  stdout: process.stdout,
  stderr: process.stderr,
  stdin: () => readFileSync(0, "utf8"),
  nowUnixSeconds: () => Math.floor(Date.now() / 1000),
});
