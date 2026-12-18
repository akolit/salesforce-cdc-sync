# Salesforce setup

What a Salesforce admin needs to do once per org (and again in each sandbox,
since a sandbox refresh copies the configuration but you usually want separate
credentials per environment).

You will end up with four values for the sync's environment:

| Variable | Where it comes from |
| --- | --- |
| `SF_LOGIN_URL` | Setup → **My Domain** → "Current My Domain URL", e.g. `https://acme.my.salesforce.com` or `https://acme--uat.sandbox.my.salesforce.com` |
| `SF_CLIENT_ID` | The External Client App's consumer key (step 3) |
| `SF_CLIENT_SECRET` | The External Client App's consumer secret (step 3) |
| topic name(s) | Step 4, or `sfsync discover` |

> Setup labels move between Salesforce releases. If a label below does not match
> exactly, search for it in Setup's Quick Find box.

## 1. Create an integration user

The sync logs in as one dedicated user. Every event and REST read is filtered by
**that user's** permissions, so this user decides what ends up in your database.

1. Setup → **Users** → **New User**.
2. A cheap and safe choice is the **Salesforce Integration** user license with the
   **Minimum Access - API Only Integrations** profile (Enterprise, Unlimited and
   Performance editions include a few of these licenses). Any license with API
   access works; a full Salesforce license is only needed for objects the
   integration license cannot see.
3. Use a real mailbox you control for the email; the username must be unique
   across all orgs (e.g. `sfsync@acme.com.uat` in a sandbox).

## 2. Give the user the permissions it needs

Create a permission set (e.g. "CDC Sync") and assign it to the integration user.
If you use the Salesforce Integration license, also assign the
**Salesforce API Integration** permission set license first.

| Permission | Why |
| --- | --- |
| **API Enabled** (System Permissions) | Pub/Sub API and REST API access |
| **Read** + **View All Records** on every object you sync (Object Settings) | Change events are only delivered for objects the user can "View All". Sharing rules are ignored by CDC, so without View All the user simply gets nothing |
| **View All Users** | Only if you sync the `User` object |
| **View All Data** | Only for objects that have no View All Records option (e.g. Task, Event), or if you subscribe to a channel's events for "all entities" |
| **Read** field access on every field you want (Object Settings → Field Permissions) | **Fields without read access are silently left out of events and REST reads.** This is the most common reason for empty columns. `sfsync check` lists the fields the user cannot see |

Also check **Setup → Session Settings**: "Lock sessions to the IP address from
which they originated" must be **off**, otherwise Pub/Sub API calls fail.

## 3. Create an External Client App (OAuth client credentials)

External Client Apps replace Connected Apps for new integrations. The sync uses
the **OAuth 2.0 Client Credentials Flow**: no browser login, no refresh token,
the app logs in "as" the integration user.

1. Setup → Quick Find **External Client App Manager** → **New External Client App**.
2. Basic information: a name such as `CDC Sync`, a contact email,
   distribution state **Local**.
3. **API (Enable OAuth Settings)** → tick **Enable OAuth**.
   * Callback URL: required by the form but unused; `https://login.salesforce.com/services/oauth2/success` is fine.
   * OAuth scopes: **Manage user data via APIs (api)**.
   * Flow enablement: tick **Enable Client Credentials Flow** (accept the warning).
   * Leave "Require secret for Web Server Flow" / "Require secret for Refresh Token Flow" ticked.
4. **Create**.
5. Open the app → **Policies** tab → **Edit** → under OAuth policies, tick
   **Enable Client Credentials Flow** and set **Run As** to the integration user
   from step 1. Save.
6. **Settings** tab → OAuth settings → **Consumer Key and Secret** (Salesforce
   emails you a verification code). Copy both into your secret store as
   `SF_CLIENT_ID` and `SF_CLIENT_SECRET`.

A new app can take a few minutes (sometimes up to 30) before logins work.
Test it:

```bash
curl -s -X POST "$SF_LOGIN_URL/services/oauth2/token" \
  -d grant_type=client_credentials -d client_id="$SF_CLIENT_ID" -d client_secret="$SF_CLIENT_SECRET"
```

The client credentials flow only works against your **My Domain** URL, not
`login.salesforce.com` / `test.salesforce.com`.

**Alternative: JWT bearer flow.** If your security team prefers certificates
over a shared secret, enable "JWT Bearer Flow" on the app instead, upload the
certificate, pre-authorize the integration user, and set `auth: jwt`,
`username` and `private_key_file` in the config.

## 4. Enable Change Data Capture

Change Data Capture (CDC) makes Salesforce publish an event for every create,
update, delete and undelete of the selected objects. Events are kept for
**72 hours**.

### Option A: the standard channel (simplest)

Setup → **Integrations** → **Change Data Capture** → move the objects you need to
**Selected Entities** → Save.

Each object then has its own topic:

| Object | Topic |
| --- | --- |
| `Account` | `/data/AccountChangeEvent` |
| `Invoice__c` (custom) | `/data/Invoice__ChangeEvent` |

Put one `topics:` entry per object in `config.yaml`. Each topic is its own
stream with its own checkpoint.

### Option B: a custom channel (several objects, one stream)

A custom channel groups several objects into one topic, for example
`/data/Mirror__chn`. It cannot be created in the Setup UI: create it with the
Metadata API (a `PlatformEventChannel` with `channelType` `data`, plus one
`PlatformEventChannelMember` per object), or the Tooling API. A minimal Metadata
API package:

```xml
<!-- platformEventChannels/Mirror__chn.platformEventChannel -->
<PlatformEventChannel xmlns="http://soap.sforce.com/2006/04/metadata">
    <channelType>data</channelType>
    <label>Mirror</label>
</PlatformEventChannel>

<!-- platformEventChannelMembers/Mirror_chn_Account.platformEventChannelMember -->
<PlatformEventChannelMember xmlns="http://soap.sforce.com/2006/04/metadata">
    <eventChannel>Mirror__chn</eventChannel>
    <selectedEntity>AccountChangeEvent</selectedEntity>
</PlatformEventChannelMember>
```

Then in `config.yaml` list the channel's objects under `objects:` (needed for
`bootstrap`, `reconcile` and automatic catch-up).

### Finding existing channels

Your org may already have CDC configured, possibly on a custom channel set up
by someone else or by a managed package. To see it:

```bash
sfsync discover --config config.yaml
```

prints every CDC topic and custom platform event the integration user can see,
ready to paste into `config.yaml`. Or run these queries yourself (Developer
Console → Query Editor → tick **Use Tooling API**):

```sql
SELECT Id, DeveloperName, MasterLabel FROM PlatformEventChannel WHERE ChannelType = 'data'
SELECT DeveloperName, EventChannel, SelectedEntity FROM PlatformEventChannelMember
```

The topic of a custom channel is `/data/<DeveloperName>` (the name already ends
in `__chn`). Channels owned by Salesforce products (for example Data Cloud's)
are best left alone: subscribe to your own.

### Limits on selected objects

Without the Change Data Capture add-on license, an org can select **5 objects**
in total across all channels (an object on two channels counts once). Objects
selected by installed managed packages in their own channels do not count. With
the add-on there is no limit. See [Limits](../README.md#limits-it-consumes).

## 5. Custom platform events (optional)

If your org already publishes its own platform events for record changes
(`/event/Something__e`, usually from a Flow or Apex trigger), the sync can
consume those instead of CDC. Give the integration user **Read** on the
platform event object, then configure a `type: platform_event` topic: see the
commented example in [`config.example.yaml`](../config.example.yaml).

## 6. Verify

```bash
sfsync check --config config.yaml
```

checks the login, that each topic can be subscribed, downloads the event
schemas, lists object fields that are missing from the events (usually missing
field access) and checks the target database.
