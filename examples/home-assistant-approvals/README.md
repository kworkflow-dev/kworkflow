# Approvals on the Home Assistant app

This Home Assistant package sends each kagent-workflows human task to the companion app and
answers approvals from its buttons. Only HA talks to the phone. The task still waits in
kagent-workflows, and the inbox records the answer.

```
worker ──POST──► HA webhook ──► actionable notification ──► phone
                                                              │ Approve / Reject
inbox /v1/tasks/respond ◄── rest_command ◄── notification action event
```

## Set up

1. In HA, save [`kagent_workflows.yaml`](kagent_workflows.yaml) as
   `/config/packages/kagent_workflows.yaml`, enable packages, and add the two secrets the
   file lists. Replace `mobile_app_phone` with your phone's notify service. Restart HA.
2. Create the worker's notify Secret in the release namespace, pointing at HA's in-cluster
   Service. Only the webhook ID protects the trigger, so treat the URL as a password:

   ```sh
   kubectl -n kagent-workflows create secret generic kw-notify \
     --from-literal=url=http://<home-assistant-service>:8123/api/webhook/<kw_notify_webhook_id>
   ```

3. Set `worker.notifySecret: kw-notify` in the chart's values.

## What to expect

- An approval arrives with Approve and Reject buttons. On iOS, the buttons ask you to unlock
  the phone first.
- A question arrives as text only, because you answer it in the inbox.
- The inbox records a tap as the inbox token's user, with the reason "answered in the Home
  Assistant app". If the household shares one inbox token, the audit can't tell people apart.
- If the tap fails, or someone already decided, a second notification says so. The task
  stays open in the inbox either way.
- To answer away from home you need a network route to HA, such as a VPN. The tap goes to HA,
  not to a cloud relay.
- Notifications set no `tag`. iOS sends the tag to Apple as the collapse ID, which Apple caps
  at 64 bytes. A task ID can be longer, and a tagged approval then never arrives.
