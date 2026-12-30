# People

Three `Person` records. A record says who a person is: the name that Workflows and
policies use, groups, and accounts in Slack, in GitHub and at an identity provider.

Today a record does two things. `suspended: true` refuses the person at every sign-in, with
a static token, and when the Slack bridge acts for them. And a person who acts in Slack from
an account that the record lists is the record's `user`, with its `groups` and its GitHub
ID. The bridge's `slack.people` must give her the same name, and its groups count for
nothing. With the record she needs no entry in `slack.people` at all, and `/kw whoami` in
Slack shows her the record's name, groups and accounts. So Alice can't approve a run that her GitHub
account started, and can approve one that someone else's did. Her GitHub ID also clears the
condition `SeparationOfDutiesUnenforced` from triggers on GitHub sources. A person needs no record to
use kworkflow. Alice's `oidc` account names her sign-in by issuer and subject. When she signs in
to the web inbox with it, she is the same alice as in Slack, with the record's groups and accounts.
Carol's record lists no sign-in, so her sign-in keeps its own name and groups. [`docs/auth.md`](../../docs/auth.md#people-and-their-records) has the rules.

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
