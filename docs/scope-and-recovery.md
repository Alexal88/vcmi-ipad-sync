# Scope, trust boundary, and recovery

## Explicit inputs

`local-config.json` is a private local file and is ignored by Git. It must name one full device identifier, one installed app bundle, one product type, the expected app version, one Mac data directory, one separate state directory, and a transport preference. Missing, extra, malformed, or placeholder values stop validation. No profile/device discovery or default identity is used by the sync command.

The Mac directory must already exist and contain `.vcmi-sync-test-profile` with the exact disposable-profile marker text from the README. A missing marker, a symbolic link, an unmarked ordinary data folder, or state nested under the game folder is rejected before device discovery. The state directory must have a matching ownership marker; a state directory with unrelated contents is left untouched and rejected.

## Data flow

The command uses USB first when `transport` is `automatic`. If it selects Network, it requires the existing pairing record and verifies the TLS certificate on Lockdown and each application channel. It does not pair, install software, configure Wi-Fi, or change system trust. It opens only the Documents directory of the configured app.

The public command enumerates only Saves on each side. Its state marker binds recovery to the Saves-v1 scope. The CLI rejects pending journal entries outside Saves, including retirement and campaign operations, before replaying any entry. Library helpers for wider data exchange are not called. Hidden files, downloads, logs, settings, symlinks, path escapes, and case/Unicode collisions are outside the contract. Before any visible replacement, it checks the source and target content, records a journal operation, and preserves overwritten bytes in the state directory. Final target content is read back and checked by SHA-256. Interrupted operations are validated and reconciled from that journal on the next explicit run.

No common baseline is imported from another machine or account. If both sides have different initial contents, the engine keeps both originals and prepares named conflict copies. Review the two originals and recovery copies before deciding what the game should use. A matching file is remembered as common by the local state. State must remain paired with the same configured Mac profile and device.

## Limits

This is a manual pass, not a filesystem watcher or a multi-file snapshot. Do not start the game while a pass is running. It cannot guarantee that all files in a save directory represent one game-state instant. It does not copy device logs, Mac logs, screenshots, telemetry, or output reports.

The tests cover fake stores and mocked device transport only. They do not prove pairing, iOS compatibility, app-version matching on a physical device, performance, or correctness on a particular user library. Those need an owner-run disposable-device acceptance before any broader use.

## Stop and recovery

If the process stops, close VCMI on both devices and retain the state directory. Rerunning with the same config first validates and replays pending journal work. Do not create a second state directory to bypass a failure, because it loses the common-version history and recovery journal.

The `backups` folder contains content-addressed copies, and the SQLite journal associates staged operations with paths and expected hashes. Keep the complete state directory until both sides have been reviewed. Do not delete conflict copies or backup files as cleanup while an operation is pending. This project intentionally ships no automatic cleanup or rollback command.

There is no installed background item to stop. Exit the foreground process with Ctrl-C. To remove the tool, deactivate the virtual environment and remove its checkout only after the test profile and state backups are no longer needed. Removing the checkout does not remove Apple pairing data or VCMI files.
