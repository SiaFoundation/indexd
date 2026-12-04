---
default: minor
---

# Allow setting a friendly name and description for apps

The `[PATCH] /account/:accountkey` admin route now accepts a `friendlyName` and `friendlyDescription` to label the apps attached to a connect key. This makes it easier to tell apart multiple accounts with the same app ID registered with the same connect key. The `[GET] /accounts` endpoint can now also be sorted by `lastUsed` using the `sortby` and `desc` query parameters.
