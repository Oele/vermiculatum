# Security

## Reporting a vulnerability

Please do not open a public issue for a security problem. Use "Report a
vulnerability" under the [Security tab](https://github.com/Oele/vermiculatum/security)
of this repository instead. That report is visible only to the maintainer
until a fix is out.

Say what goes wrong, under which conditions, and if you can, how to
reproduce it. You will get an answer within a week.

## What is covered

Both crates: `vermiculatum` (the core) and `vermiculatum-matrix-sdk` (the
bridge to matrix-rust-sdk). Examples of what counts:

- media keys reaching anyone other than the call's members, or keys being
  taken from someone who is not a member or from another device than the
  one the member claims;
- the OpenID token going to a token service the library should not trust;
- a membership, notification or decline being accepted for a user or
  device that did not send it;
- anything that lets a room member make another client crash or hang.

The programs under `examples/` are test tools, not meant for production;
problems in them are welcome as ordinary issues.

## Supported versions

Only `main` gets fixes. There are no releases yet; applications pin a git
revision, so update to the revision with the fix.

## Problems in other projects

If the cause is in a dependency, such as matrix-rust-sdk, ruma or LiveKit's
SDK, it is reported to that project through its own security channel, in
agreement with the reporter.
