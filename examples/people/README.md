# People

Three `Person` records. A record says who a person is: the name that Workflows and
policies use, groups, and accounts in Slack and GitHub.

Today a record does one thing. `suspended: true` refuses the person at every sign-in, with
a static token, and when the Slack bridge acts for them. A person needs no record to use
kworkflow. The `groups` and `accounts` give the person nothing yet, and nothing links Slack
to a record. [`docs/auth.md`](../../docs/auth.md#people-and-their-records) has the rules.

## Files

1. `people.yaml`. Alice with groups and accounts, Carol under an email address, and Bob,
   who is suspended.

## Fill in

- The namespace. The server reads the records in the release namespace only.
- Each `user`, as the inbox names the person. That is a static token's user, or an OIDC
  username with its prefix.
- Each record's name. It is the user when the user is a valid object name. Otherwise it is
  `u-` and the first 32 hex digits of the user's SHA-256, which the comment in
  `people.yaml` shows how to print. The API server refuses a name of another shape. It
  accepts a `u-` name with the wrong 32 hex digits, because it can't hash. The server then
  sets `NameMismatch` on the record and refuses the person.

The chart's `people.records` value creates the same records and computes each name.

## Check

```shell
kubectl -n kworkflow get people
```

The `Suspended` column shows who is refused. A record with the condition `NameMismatch` or
`Conflict` has a mistake that `kubectl describe` explains.
