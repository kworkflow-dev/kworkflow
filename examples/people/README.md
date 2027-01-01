# People

Five `Person` records and one `Group`. A record says who a person is: the name that Workflows and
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
  made her inactive. With `people.scim` on, a push writes that block, and her `source` and
  `externalID` are what hand her record to it. Here an administrator wrote `inactive` by hand. Take
  it out to let her in again, until the next push writes it. To take out the whole `scim` block,
  delete the record.

- **Erin** is handed over to a push, as Dana is, and has an address and no Slack account. With
  `people.connect.byEmail`, the first message from the Slack account whose confirmed address is hers connects it.

- **release-approvers** is a `Group` that an operator wrote by hand. Its name is the group of each person in good order whom `users` lists, with or without a `scim` block. Dana is inactive and `nobody-yet` has no record, so they get nothing.

- **Site Team** is a `Group` of pushed people. Its members are the UIDs of `Person` records of the same
  source, and each has the group `pocket-id:Site Team`, which a policy names. Fill the UIDs in from
  `kubectl get people`. The UIDs in the file are placeholders that nobody has, so replace them. A member who is inactive, such as Dana, gets nothing from it. With SCIM on for the source, the push writes and deletes the Groups of that source, so write one by hand only for a source that no push uses. The name of a Group follows from its
  source and ID. [`docs/auth.md`](../../docs/auth.md#groups-of-people) has the rules.

## Files

1. `people.yaml`. The five records and the two groups.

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

## Let an identity provider push people

With `people.scim` on, Pocket ID makes a record for each person who isn't here, and refuses the people
it disables or removes. Hand each record made by hand over first, as Dana's is, then set:

```yaml
server:
  oidc: {issuer: https://id.example.com, clientID: <the client's ID>, usernameClaim: sub}
people:
  scim: {tokensSecret: scim-tokens, source: pocket-id}
```

[Take people from an identity provider](../../docs/operations.md#take-people-from-an-identity-provider)
has the steps in order.

Add `connect: {byEmail: true}` under `people` for [Slack by address](../../docs/operations.md#connect-slack-by-address). A
person whom Pocket ID pushed then writes to the bot once, reads "I've connected your Slack account", and asks again. **Erin**
shows the record that this works on: her `scim` block has an `email`, which a push writes, and no Slack account. When Slack has
confirmed the same address for her account, the first message adds it.

## Check

```shell
kubectl -n kworkflow get people
```

The `Suspended` and `Inactive` columns show who is refused. A record with the condition `NameMismatch` or
`Conflict` has a mistake that `kubectl describe` explains.
