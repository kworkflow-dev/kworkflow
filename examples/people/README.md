# People

Four `Person` records. A record says who a person is: the name that Workflows and
policies use, groups, and accounts in Slack, in GitHub and at an identity provider. Nobody acts
in Slack without a record that lists their Slack account. To sign in to the web inbox a person needs none. [`docs/auth.md`](../../docs/auth.md#people-and-their-records)
has the rules.

- **Alice** is one person in Slack and in the web inbox, because her record lists both accounts. In
  each she has the record's name, groups and GitHub ID. So she can't approve a run that her GitHub
  account started, and can approve one that someone else's did. Her GitHub ID also clears the
  condition `SeparationOfDutiesUnenforced` from triggers on GitHub sources.
- **Carol** has a record that lists no account. Her sign-in keeps the name and groups that it has
  without a record, and `suspended: true` here would refuse her.
- **Bob** is suspended. The inbox refuses him at every sign-in, with a static token, and when the
  Slack bridge acts for him.
- **Dana** is refused the same way, through `scim.inactive`, which says that an identity provider
  made her inactive. Nothing in kworkflow serves SCIM yet, so no push writes the block, and an
  administrator writes it here by hand. Take out `inactive` to let her in again. To
  take out the whole `scim` block, delete the record.

## Files

1. `people.yaml`. The four records.

## Fill in

- The namespace. The server reads the records in the release namespace only.
- Each `user`, the name that your policies use. For a person whose record lists no account, that is
  a static token's user, or an OIDC username with its prefix. When you come from an older release with entries in
  `slack.people`, keep the name that each person has there.
- Each account. `/kw whoami` in Slack shows a person whom kworkflow doesn't know their Slack
  account, and the web inbox shows a person their sign-in.
  `gh api users/octocat --jq .id` prints a GitHub ID.
- Each record's name. It is the user when the user is a valid object name. Otherwise it is
  `u-` and the first 32 hex digits of the user's SHA-256, which the comment in
  `people.yaml` shows how to print. The API server can't hash, so it accepts a `u-` name with the
  wrong digits. The server then sets `NameMismatch` on the record and refuses the person.

The chart's `people.records` value creates the same records and computes each name.

## Check

```shell
kubectl -n kworkflow get people
```

The `Suspended` and `Inactive` columns show who is refused. A record with the condition `NameMismatch` or
`Conflict` has a mistake that `kubectl describe` explains.
