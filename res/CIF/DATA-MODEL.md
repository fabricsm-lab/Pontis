# CIF 1.0 – Data model of the scoped application `acn_cif`

Specification of the CIF skeleton, built from the LLD v0.5, chapter 2.4 (tables, fields, roles) and the
ERD (`doc/resources/diagrams/erd.mmd`). It is implemented by the CIF developers in ServiceNow Studio, in the
application `acn_cif`, and delivered as update sets in `` (D-24), in this order:
`CIF_1.0_01_Data_model`, `CIF_1.0_02_Roles_and_ACL`, `CIF_1.0_03_Navigation`. Before starting a step, select or
create its update set in the application scope, so that the changes do not land in the "Default" update set.

Application: **Common Integration Framework**, scope `acn_cif`, sys_id `abe5473a360a43b9be81d6b13750cc7e` (D-24).

Conventions
- Tables are in the scope `acn_cif`, extend no other table and have no number prefix.
- Columns carry no `u_` prefix (scoped tables). Choice values are lowercase codes; the labels are in the tables below.
- `Str(n)` = String with max length n; `Ref → t` = Reference to table t; `Bool` = True/False; `Int` = Integer;
  `DT` = Date/Time; `Tbl` = Table Name; `Doc` = Document ID; `Cond` = Conditions; `FList` = Field List;
  `Choice` = String choice field (dropdown with --None-- only where marked "optional").
- **M** = mandatory, **U** = unique, **D** = display field of the table, **A** = table audited.
- Deviations from the LLD v0.5 are marked with the decision that introduced them (D-25 … D-69).

---

## 1. Configuration tables

### 1.1 `acn_cif_profile` – Interface Profile (A)

| Column | Label | Type | Flags | Notes |
|---|---|---|---|---|
| interface_id | Interface ID | Str(40) | M U D | technical code, e.g. `pipeline`: lowercase letters, digits and underscore, starting with a letter, no spaces or other special characters (`^[a-z][a-z0-9_]{1,39}$`); unique; validated on save (Business Rule, message to the user), read-only once the profile has been activated; the readable name is `name` (D-54) |
| name | Name | Str(100) | M | |
| description | Description | Str(1000) | | |
| status | Status | Choice | M | `active` Active, `inactive` Inactive; default `inactive` |
| target_tables | Target tables | Str(1000) | | comma separated table names (e.g. `sc_req_item,incident`), D-27 |
| correlation_field | Correlation field | Str(80) | | default `correlation_id` |
| configuration_profile | Configuration profile | Choice | M | `production` Production, `preproduction` Pre-Production, `test` Test, `development` Development, `simulator` Simulator; default `development` |
| agent | Agent | Ref → acn_cif_agent | M | Pontis backend of the profile, e.g. `karaf.dc1`: ECC agent, sync / management calls, configuration load (D-26, D-39); reference qualifier `active=true` |
| channel_override | Channel override | Choice (optional) | | empty = by execution type, `ecc` ECC only, `rest` REST only |
| transport | Transport | Choice | M | `activemq` ActiveMQ, `kafka` Kafka; default `activemq` |
| paused | Paused (maintenance) | Bool | | default false; new messages stay queued (D-55) |
| security_level | Security level | Choice | M | `standard` Standard, `high` High; default `standard`; High: the secrets of the profile are set only on the backend (`acn:secret-set`), never from CIF (D-69) |
| retry_count | Sending retry count | Int | | asynchronous only; default 5 |
| retry_interval | Sending retry interval (s) | Int | | first redelivery delay, default 5, geometric ratio 4 |
| send_timeout | Sending timeout (ms) | Int | | timeout of the external call; synchronous messages use the lower of this and the message timeout |
| max_in_flight | Max in flight | Int | | optional limit of messages claimed for the profile (D-49); empty = backend limit |
| rate_limit | Rate limit | Int | | optional maximum calls per second to the external system; 429 Retry-After honoured (D-76) |
| attachment_max_size | Attachment max size (MB) | Int | | default 10; larger files are refused with CIF-413 (D-67) |
| attachment_types | Attachment types | Str(1000) | | comma separated extensions allowed, e.g. `pdf,txt,csv,xml,json,png,jpg,docx,xlsx`; empty = no file transfer (D-67) |
| owner_group | Owner group | Ref → sys_user_group | | |
| error_group | Error group | Ref → sys_user_group | | |
| version | Version | Int | | default 1; read-only on the form |

### 1.2 `acn_cif_parameter` – Connector Parameter (A) (D-66, D-69)

One record per setting of the connector instance of a profile (1.13). The settings available, their type and
validation come from the connector catalog published by Pontis (1.11, 1.12); the form of the connector instance shows
one field per property of level `instance`. Secrets are **never stored in ServiceNow** (D-69): for a property of type
`secret` the value is the generated reference of the local secret, and the secret itself is entered in the
non-persisted dialog "Set secret", which sends it at once to the backend (`/pontis/cif/v1/secrets`).

| Column | Label | Type | Flags | Notes |
|---|---|---|---|---|
| connector_instance | Connector instance | Ref → acn_cif_connector_instance | M | |
| property | Property | Ref → acn_cif_connector_property | M D | reference qualifier: level `instance` properties of the connector of the instance; unique per instance |
| value | Value | Str(4000) | | plain value; for a `secret` property the reference `karaf:<interface_id>.<property>`, generated and read-only |
| secret_state | Secret state | Choice (optional) | | `secret` properties only, reported by the backend: `missing` Missing, `set` Set, `partial` Missing on some nodes |
| secret_version | Secret version | Int | | incremented by the backend at each change; never the value |
| secret_set_at | Secret set at | DT | | |
| secret_set_by | Secret set by | Str(100) | | CIF user, or `karaf:<user>` when set on the console |
| apply_state | Apply state | Choice (optional) | | properties of scope `backend` only: `pending` Pending, `applied` Applied, `error` Error, `drift` Drift (the backend has another value); detail per node in 2.5 |
| description | Description | Str(1000) | | |

### 1.3 `acn_cif_message` – Message Template (A)

| Column | Label | Type | Flags | Notes |
|---|---|---|---|---|
| profile | Profile | Ref → acn_cif_profile | M | |
| message_id | Message ID | Str(40) | M D | e.g. `CREATE_VM`; unique per profile |
| message_type | Message type | Choice | M | `CreateEntry`, `UpdateEntry`, `GetEntry`, `GetEntryList`, `DeleteEntry` (value = label; DeleteEntry D-116) |
| execution_type | Execution type | Choice | M | `async` Asynchronous, `sync` Synchronous |
| direction | Direction | Choice | M | `outbound` Outbound, `inbound` Inbound |
| target_table | Target table | Tbl | M | |
| operation | Operation | Choice (optional) | | inbound only: `create` Create, `update` Update, `upsert` Upsert |
| route | Route | Str(100) | | dedicated route ID for L2 interfaces (D-27) |
| identification_rule | Identification rule | Str(1000) | | inbound only: XPath |
| dedup_rule | Deduplication rule | Str(1000) | | inbound only, optional: XPath of a unique event id (e.g. eventId) (D-59) |
| ordering_rule | Ordering rule | Str(1000) | | inbound only, optional: XPath of the event time; older events for the same target record are discarded (D-59) |
| hub_event_type | Hub event type | Str(255) | | inbound only, TMF: event type subscribed through the hub of the profile, copied from the template (D-113) |
| ack_status | Acknowledgement status | Int | | inbound async only: HTTP status returned to the caller, default 202 (e.g. 201 for TMF) (D-59) |
| write_channel | Write channel | Choice (optional) | | inbound only: `direct` Direct (default), `ire` IRE |
| order | Order | Int | | default 100 |
| timeout | Timeout (ms) | Int | | synchronous only; default 8000 |
| outbound_uri | Outbound URI | Str(1000) | | REST: URI template; SOAP: endpoint, operation, SOAPAction |
| connector_settings | Connector settings | JSON | | values of the level `message` properties of the connector of the profile (1.12), e.g. SQL statement, file name pattern, mail subject, SOQL query; edited in a form built from the catalog (D-66) |
| attachments | Attachments | Choice (optional) | | outbound only: `none` None (default), `all` All attachments of the target record, `new` Attachments added since the last successful send (D-67) |
| simulator_response | Simulator response | Str(65000) | | sample body (JSON or XML) answered to the outbound message when the profile is in simulator mode; IN or FAULT run on it (D-105) |
| simulator_status | Simulator status | Int | | HTTP status of the sample answer, default 200 (2xx success, 401/403 FAULT, 408/429/502/503/504 retried, others FAULT) (D-105) |
| simulator_delay | Simulator delay (ms) | Int | | delay before the sample answer, default 0; beyond the timeout of the call → CIF-504 (D-105) |
| template | Template | Ref → acn_cif_template | | template the message was instantiated from; empty for custom messages (D-60) |
| template_version | Template version | Str(20) | | version of the template at instantiation; a newer template version is shown as update available, never applied automatically |
| status | Status | Choice | M | `active` Active, `inactive` Inactive; default `inactive` |

### 1.4 `acn_cif_header` – HTTP Header (A)

| Column | Label | Type | Flags | Notes |
|---|---|---|---|---|
| connector_instance | Connector instance | Ref → acn_cif_connector_instance | | header of the connection, sent with every message of the profile (D-66) |
| message | Message | Ref → acn_cif_message | | header of one message, added to or overriding the connection headers; exactly one of `connector_instance` and `message` is set |
| name | Name | Str(100) | M D | `Authorization` is rejected (non-negotiable rule 8; enforced later by a business rule) |
| value_type | Value type | Choice | M | `static` Static, `attribute` Attribute, `parameter` Parameter, `secret` Secret, `generator` Generator |
| value | Value | Str(1000) | | static value, attribute name, property name, name of a `secret` property of the connector instance (the secret is resolved on the backend, D-69) or generator (`correlationId`, `timestamp`, `uuid`) |
| active | Active | Bool | | default true |

### 1.5 `acn_cif_attribute` – Message Attribute (A)

| Column | Label | Type | Flags | Notes |
|---|---|---|---|---|
| message | Message | Ref → acn_cif_message | M | |
| part | Part | Choice | M | `request` Request, `response` Response, `inbound` Inbound, `inbound_response` Inbound response |
| name | Name | Str(255) | M D | e.g. `hostname`, `disks[0].sizeGb`, `vm.cpu`; unique per message and part |
| type | Type | Choice | M | `string` String, `integer` Integer, `decimal` Decimal, `boolean` Boolean, `datetime` Date-time; default `string` |
| mandatory | Mandatory | Bool | | |
| key | Key | Bool | | inbound part only |
| masked | Masked | Bool | | |
| default_value | Default value | Str(1000) | | |
| description | Description | Str(1000) | | |

### 1.6 `acn_cif_trigger` – Trigger Rule (A)

| Column | Label | Type | Flags | Notes |
|---|---|---|---|---|
| message | Message | Ref → acn_cif_message | M D | outbound messages only (reference qualifier) |
| table | Table | Tbl | M | |
| when | When | Choice | M | `insert` Insert, `update` Update, `insert_update` Insert or Update, `form_load` Form load, `field_change` Field change |
| fields_changed | Fields changed | FList (dependent on `table`) | | |
| condition | Condition | Cond (dependent on `table`) | | |
| run_once | Run once | Bool | | |
| order | Order | Int | | default 100 |
| active | Active | Bool | | default false |

### 1.7 `acn_cif_mapping` – Message Mapping (A)

| Column | Label | Type | Flags | Notes |
|---|---|---|---|---|
| message | Message | Ref → acn_cif_message | M | |
| part | Part | Choice | M | same values as the attribute part |
| attribute | Attribute | Ref → acn_cif_attribute | M D | reference qualifier: attributes of the message and part |
| field | Field | Str(255) | M | field, dot-walk, `variables.<name>` or static value |
| format | Format | Str(255) | | `trim`, `upper`, `lower`, `number`, `date:<pattern>`, `split:<sep>`, `join:<sep>`, `truncate:<n>` |
| write_mode | Write mode | Choice (optional) | | Response / Inbound: `set` Set, `set_if_empty` Set if empty, `append` Append |
| status | Status | Choice | M | `enabled` Enabled, `disabled` Disabled; default `enabled` |

### 1.8 `acn_cif_transformation` – Transformation (A)

| Column | Label | Type | Flags | Notes |
|---|---|---|---|---|
| message | Message | Ref → acn_cif_message | M | |
| type | Type | Choice | M | `OUT`, `IN`, `FAULT` (value = label) |
| language | Language | Choice | M | `xslt2` XSLT 2.0, `xslt3` XSLT 3.0, `jsonata` JSONata; default `xslt3` |
| order | Order | Int | | default 100 |
| source | Source | Script (Plain) | M | XSLT or JSONata text, up to 65000 characters |
| version | Version | Int | | default 1; read-only on the form |
| active | Active | Bool | | default true |
| name | Name | Str(100) | D | not in the LLD (D-27): readable label in the lists, e.g. `CREATE_VM OUT` |

### 1.9 `acn_cif_transform_source` – Transform Source (D-28, not in the LLD v0.5)

One record per source uploaded for a transformation (XSLT or JSONata), kept for history, comparison and rollback.
Created by CIF each time the source of a transformation is saved (business rule, later), with `analysis_status =
pending`; CIF then sends the source and the declared attributes of the message to Pontis, which compiles and
analyses it and returns the result in the same call (D-28, D-29). `acn_cif_transformation` keeps the current source
and version, the ones loaded by Pontis.

| Column | Label | Type | Flags | Notes |
|---|---|---|---|---|
| transformation | Transformation | Ref → acn_cif_transformation | M | |
| version | Version | Int | M D | 1, 2, 3 …; unique per transformation |
| source | Source | Script (Plain) | M | the source exactly as uploaded |
| analysis_status | Analysis status | Choice | M | `pending` Pending, `ok` OK, `warning` Warning, `error` Error; default `pending` |
| detected_attributes | Detected attributes | JSON | | from Pontis: IN / FAULT = attributes produced, OUT = attributes read; name or pattern (`disks[*].sizeGb`), optional, source path, declared type |
| analysis_messages | Analysis messages | Str(4000) | | from Pontis: compilation errors, unknown names (with suggestion), unused attributes, dynamic names |
| analyzed_at | Analyzed at | DT | | |
| analyzed_by | Analyzed by | Str(100) | | Pontis node that answered |
| warning_accepted | Warning accepted | Bool | | set by the admin to allow the activation of the message with a `warning` analysis |

### 1.10 `acn_cif_template` – Integration Template (A) (D-60)

One record per **message template**: a ready-made message (resource operation or event) that an administrator
instantiates (clones) into an existing profile. No profile-level templates and no packages. The created message is
an independent copy that keeps a link to the template and its version.

| Column | Label | Type | Flags | Notes |
|---|---|---|---|---|
| name | Name | Str(100) | M D | e.g. `TMF621 – Create Trouble Ticket` |
| category | Category | Choice | M | `tmf` TMF, `sap` SAP, `jira` Jira, `servicenow` ServiceNow, `salesforce` Salesforce, `custom` Custom |
| api | API | Str(40) | | e.g. `TMF621`; optional outside TMF |
| api_version | API version | Str(20) | | e.g. `v4` |
| version | Template version | Str(20) | M | version of the template; the instantiated message keeps it |
| direction | Direction | Choice | M | as on the message |
| message_type | Message type | Choice | M | as on the message |
| execution_type | Execution type | Choice | M | as on the message |
| default_target_table | Default target table | Tbl | M | target of the default mapping, e.g. `incident` |
| connector | Connector | Ref → acn_cif_connector | M | connector the profile must use, e.g. `tmf` |
| required_parameters | Required parameters | Str(1000) | | comma separated connector properties the connector instance must define |
| hub_event_type | Hub event type | Str(255) | | inbound TMF event templates: event type subscribed through the hub |
| definition | Definition | JSON | M | attributes, default mapping (on the default target table), transformations OUT / IN / FAULT with the state table, headers, identification / dedup / ordering rules, `ack_status`, proposed trigger rules |
| description | Description | Str(4000) | | purpose, coverage, notes for the integrator |
| status | Status | Choice | M | `active` Active, `deprecated` Deprecated |

### 1.11 `acn_cif_connector` – Connector (D-66, not in the LLD v0.5)

Catalog of the connector types, **written by Pontis** (CIF REST API `catalog`, at start-up and after a connector
feature is installed); read-only for the CIF users. Connector features are deployed only locally on the node
(`feature:install pontis-<name>`); CIF instantiates only the connectors the node has published (D-71).

| Column | Label | Type | Flags | Notes |
|---|---|---|---|---|
| name | Name | Str(40) | M U D | `http` (REST and SOAP), `tmf`, `jdbc`, `ldap`, `ssh`, `sftp`, `jms`, `kafka`, `odata`, `graphql`, `salesforce`, `mail` |
| label | Label | Str(100) | M | e.g. `SFTP files` |
| version | Version | Str(40) | | version of the connector in Pontis |
| directions | Directions | Choice | M | `outbound` Outbound only, `both` Outbound and inbound |
| feature | Karaf feature | Str(100) | | e.g. `pontis-sftp` |
| agents | Installed on | List → acn_cif_agent | | backends where the connector is available |
| description | Description | Str(1000) | | |
| status | Status | Choice | M | `available` Available, `deprecated` Deprecated |

### 1.12 `acn_cif_connector_property` – Connector Property (D-66, not in the LLD v0.5)

Description of each setting of a connector, written by Pontis with the catalog; the CIF forms are built from it.

| Column | Label | Type | Flags | Notes |
|---|---|---|---|---|
| connector | Connector | Ref → acn_cif_connector | M | |
| name | Name | Str(80) | M D | e.g. `host`, `port`, `username`, `password`, `proxy.host`, `directory`; unique per connector |
| label | Label | Str(100) | M | |
| level | Level | Choice | M | `instance` Connector instance, `message` Message |
| scope | Scope | Choice | M | `call` read by Pontis with the configuration, `backend` applied by Pontis as a Karaf resource (pool, consumer, client) |
| direction | Direction | Choice | | `outbound`, `inbound`, empty = both |
| type | Type | Choice | M | `string`, `integer`, `boolean`, `choice`, `duration`, `secret`, `certificate`, `table` |
| mandatory | Mandatory | Bool | | |
| default_value | Default value | Str(1000) | | |
| choices | Choices | Str(1000) | | comma separated, type `choice` |
| validation | Validation | Str(255) | | regular expression |
| environment_specific | Environment specific | Bool | | the value differs per environment (host, user …): not copied by export, asked at import |
| order | Order | Int | | |
| description | Description | Str(1000) | | |

### 1.13 `acn_cif_connector_instance` – Connector Instance (D-66, not in the LLD v0.5)

The connection of a profile to its external system: one concrete configuration of a connector, e.g. ssh on host X,
port Y, user Z. Exactly one per profile, never shared. For inbound connectors it is also the source of the messages
of the profile (HTTP `/pontis/receive/{interfaceId}`, IMAP mailbox, SFTP directory, Kafka / JMS consumer,
Salesforce change events); the identification rule of the messages picks the message inside the profile.

| Column | Label | Type | Flags | Notes |
|---|---|---|---|---|
| profile | Profile | Ref → acn_cif_profile | M U | one instance per profile |
| name | Name | Str(100) | M D | e.g. `Jira production` |
| connector | Connector | Ref → acn_cif_connector | M | reference qualifier: connectors installed on the agent of the profile |
| direction | Direction | Choice | M | `outbound` Outbound, `inbound` Inbound, `both` Both; inbound only on connectors with `directions = both` |
| trust_certificate | Trust certificate | Ref → sys_certificate | | PEM read by Pontis with the configuration (`trust_certificate.pem_certificate`, D-98); empty: trust store of the JVM |
| client_cert_alias | Client certificate alias | Str(100) | | outbound mutual TLS only; entry of the backend keystore `etc/keystores/<interface_id>.p12`, password `karaf:<interface_id>.keystore.password` (D-98) |
| hub_subscription | Hub subscription | Str(255) | | TMF only, written by Pontis: id of the subscription at the hub of the external system (D-113) |
| settings_version | Settings version | Int | | incremented at each change of a parameter or connection header |
| apply_state | Apply state | Choice | | summary of the backend scope settings: `applied` Applied, `pending` Pending, `error` Error, `drift` Drift |
| description | Description | Str(1000) | | |

---

## 2. Operational tables

### 2.1 `acn_cif_transaction` – Transaction

| Column | Label | Type | Flags | Notes |
|---|---|---|---|---|
| correlation_id | Correlation ID | Str(40) | M U D | `CIF-yyyy-nnnnnnn`, generated by CIF (later, with the dispatcher); `PNT-yyyy-xxxxxxxxxxxx` (12 base32 characters, random) generated by Pontis for an inbound message (D-103) |
| profile | Profile | Ref → acn_cif_profile | M | |
| message | Message | Ref → acn_cif_message | M | |
| direction | Direction | Choice | M | `outbound`, `inbound` |
| channel | Channel | Choice | M | `ecc` ECC, `https` HTTPS |
| target_table | Target table | Tbl | | |
| target_record | Target record | Doc (dependent on `target_table`) | | |
| ecc_output | ECC output | Ref → ecc_queue | | asynchronous only |
| ecc_input | ECC input | Ref → ecc_queue | | asynchronous only |
| state | State | Choice | M | `queued` Queued, `sent` Sent, `accepted` Accepted, `retrying` Retrying, `success` Success, `failed` Failed, `cancelled` Cancelled; default `queued` |
| attempts | Attempts | Int | | default 0 |
| next_attempt | Next attempt | DT | | |
| request | Request | Str(65000) | | canonical envelope, masked attributes replaced |
| response | Response | Str(65000) | | idem |
| http_status | HTTP status | Int | | |
| error_code | Error code | Str(20) | | `CIF-400` … `CIF-504` |
| error_message | Error message | Str(1000) | | |
| sent_at | Sent at | DT | | |
| accepted_at | Accepted at | DT | | |
| completed_at | Completed at | DT | | |
| duration_ms | Duration (ms) | Int | | |
| chain_depth | Chain depth | Int | | default 0; parent depth + 1 when triggered while CIF applies another transaction; above `acn_cif.chain.maxDepth` (default 5) the message is not sent (D-68) |
| parent_transaction | Parent transaction | Ref → acn_cif_transaction | | transaction whose response or inbound triggered this one (D-68) |
| attachments | Attachments | Str(4000) | | JSON list of the files transferred: name, size, SHA-256, attachment sys_id; never the content (D-67) |

### 2.2 `acn_cif_error_log` – Error Log

| Column | Label | Type | Flags | Notes |
|---|---|---|---|---|
| transaction | Transaction | Ref → acn_cif_transaction | | empty outside a transaction |
| profile | Profile | Ref → acn_cif_profile | | |
| source | Source | Choice | M | `cif` CIF, `pontis` Pontis |
| code | Code | Str(20) | M D | |
| message | Message | Str(1000) | M | |
| detail | Detail | Str(65000) | | masked attributes replaced |
| node | Node | Str(100) | | Pontis node |
| created | Created | DT | | time reported by the source (D-27); `sys_created_on` remains the time of the record |

### 2.3 `acn_cif_agent` – Agent (D-26)

Pontis backend (D-39): one Pontis node in release 1 (D-70; clustering in the next release), in its network zone, polling the ECC Queue under its
agent name. Created by the pairing (D-65): the backend administrator generates a one-time code bound to the instance
URL (`acn:pairing-code`), the CIF backend administrator enters the endpoint URL and the code, Pontis verifies the
instance with a call back to it, and the credentials and certificates are exchanged in both directions. The CIF dispatcher takes the endpoint, the authentication profile
and the mutual TLS protocol profile of the synchronous and management calls from the agent of the profile.

| Column | Label | Type | Flags | Notes |
|---|---|---|---|---|
| name | Name | Str(100) | M U D | ECC agent, e.g. `karaf.dc1` |
| description | Description | Str(1000) | | e.g. data center, environment |
| network_zone | Network zone | Str(100) | | e.g. `DC1`, `DMZ`, `Azure West Europe`; informative |
| endpoint_url | Endpoint URL | Str(1000) | | base URL of the endpoint of the backend (directly or through a reverse proxy), e.g. `https://pontis-dc1.client.local:4569/pontis` |
| auth_type | Authentication type | Choice | | `oauth2` OAuth2, `basic` Basic |
| auth_profile | Authentication profile | Doc | | `oauth_entity_profile` (OAuth2) or `sys_auth_profile_basic` (Basic), passed to `setAuthenticationProfile`; created at pairing |
| protocol_profile | Protocol profile | Ref → sys_protocol_profile | | mutual TLS profile (client keystore of the instance), passed to `setMutualAuth` |
| server_certificate | Server certificate | Ref → sys_certificate | | TLS certificate of the backend endpoint, received at pairing and pinned (D-65) |
| integration_user | Integration user | Ref → sys_user | | user created at pairing, with which the backend calls the instance (D-65) |
| pairing_state | Pairing state | Choice | M | `unpaired` Unpaired, `pending` Pending, `paired` Paired, `revoked` Revoked; default `unpaired`; only paired agents receive calls and configuration |
| paired_at | Paired at | DT | | |
| paired_by | Paired by | Ref → sys_user | | |
| active | Active | Bool | | default false; only active and paired agents can be assigned to profiles and receive calls |
| status | Status | Choice | | `up` Up, `degraded` Degraded (DLQ growing or errors), `down` Down (no heartbeat for 3 intervals), `incompatible` Incompatible (no common contract version, D-74); derived from the node |

### 2.4 `acn_cif_agent_node` – Agent Node (D-26, D-31, not in the LLD v0.5)

One record per Pontis node of the agent (exactly one in release 1, D-70; kept for the clustering of the next release), written only by the heartbeat of that node (upsert by agent + node_id
through the CIF Scripted REST API). The heartbeat answer returns the current configuration version; a node with an
older `config_version` refreshes itself.

| Column | Label | Type | Flags | Notes |
|---|---|---|---|---|
| agent | Agent | Ref → acn_cif_agent | M | |
| node_id | Node ID | Str(100) | M D | unique per agent |
| host | Host | Str(255) | | host name of the node |
| version | Version | Str(40) | | Pontis bundle version |
| smeasy_version | SMEasy version | Str(40) | | |
| karaf_version | Karaf version | Str(40) | | |
| java_version | Java version | Str(40) | | |
| contract_versions | Contract versions | Str(40) | | CIF ↔ Pontis contract versions supported by the node, e.g. `1.0` (D-74) |
| started_at | Started at | DT | | reported by the node |
| last_heartbeat | Last heartbeat | DT | | **set by CIF on reception** (instance clock), never by the node |
| heartbeat_interval | Heartbeat interval | Int | | seconds; the node is `down` after 3 missed intervals |
| last_poll | Last poll | DT | | last ECC poll, reported by the node |
| last_refresh | Last refresh | DT | | last configuration refresh applied, reported by the node |
| config_version | Configuration version | Str(40) | | version of the configuration loaded on the node |
| expiring_certificates | Expiring certificates | Str(4000) | | JSON `[{"alias":"…","expires":"…"}]`, local certificates expiring within 30 days; never key material |
| last_error | Last error | Str(4000) | | last technical error |
| status | Status | Choice | | `up` Up, `degraded` Degraded (reported by the node); `down` Down (set by CIF: no heartbeat for 3 intervals) |

### 2.5 `acn_cif_node_profile` – Node Profile (D-31, not in the LLD v0.5)

One record per node and profile, written by the heartbeat of the node in the same transaction as 2.4 (upsert by
node + profile). No traffic statistics: they come from the transaction log.

| Column | Label | Type | Flags | Notes |
|---|---|---|---|---|
| node | Node | Ref → acn_cif_agent_node | M | |
| profile | Profile | Ref → acn_cif_profile | M D | |
| state | State | Choice | | `active` Active, `paused` Paused, `secret_missing` Secret missing, `error` Error, `inactive` Inactive |
| config_version | Configuration version | Str(40) | | version of the profile loaded on the node |
| settings_version | Settings version | Int | | version of the connector instance settings applied on the node (D-66) |
| settings_error | Settings error | Str(1000) | | why a backend scope setting could not be applied |
| missing_secrets | Missing secrets | Str(4000) | | comma separated references that do not resolve on the node (e.g. `karaf:pipeline.outbound.password`); never values |
| queue_depth | Queue depth | Int | | messages in `cif.<PROFILE>` on the node (D-70) |
| dlq_count | DLQ count | Int | | messages in `cif.<PROFILE>.DLQ` on the node |
| last_success | Last success | DT | | last successful external call |
| last_failure | Last failure | DT | | last failed external call |

### 2.6 Retention (D-75)

Platform Table Cleaner (`sys_auto_flush`) and a scheduled job, values in system properties:

| Property | Default | Effect |
|---|---|---|
| `acn_cif.retention.payloadDays` | 30 | `request` and `response` of the transactions cleared |
| `acn_cif.retention.transactionDays` | 180 | transactions deleted (with their error log entries) |
| `acn_cif.retention.errorLogDays` | 90 | error log entries outside a transaction deleted |
| `acn_cif.retention.transformSourceVersions` | 20 | versions kept per transformation (older non-current ones deleted) |
| `acn_cif.chain.maxDepth` | 5 | maximum chain depth (D-68) |

Nodes without heartbeat are marked `down` and deleted manually.

---

## 3. Indexes and uniqueness

| Table | Columns | Kind |
|---|---|---|
| acn_cif_profile | interface_id | unique |
| acn_cif_message | profile, message_id | unique (composite) |
| acn_cif_parameter | connector_instance, property | unique (composite) |
| acn_cif_connector | name | unique |
| acn_cif_connector_property | connector, name | unique (composite) |
| acn_cif_connector_instance | profile | unique |
| acn_cif_attribute | message, part, name | unique (composite) |
| acn_cif_transform_source | transformation, version | unique (composite) |
| acn_cif_agent | name | unique |
| acn_cif_agent_node | agent, node_id | unique (composite) |
| acn_cif_node_profile | node, profile | unique (composite) |
| acn_cif_node_profile | profile, state | index (profiles with a missing secret / error) |
| acn_cif_transaction | correlation_id | unique |
| acn_cif_transaction | target_table, target_record | index (related list on the target record) |
| acn_cif_transaction | state, next_attempt | index (retry job) |
| acn_cif_transaction | parent_transaction | index (chain) |
| acn_cif_error_log | transaction | index |

---

## 4. Roles and access

| Role | Contains | Purpose |
|---|---|---|
| `acn_cif.viewer` | – | read-only access to configuration and logs |
| `acn_cif.operator` | `acn_cif.viewer` | transactions and error logs, replay, retry, pause of a profile, agent status |
| `acn_cif.admin` | `acn_cif.operator` | full configuration, activation of triggers, configuration refresh |
| `acn_cif.backend_admin` | `acn_cif.viewer` | pairing and revocation of backends, connector features of a backend (D-65); not contained in `acn_cif.admin` |
| `acn_cif.integration` | – | integration user of Pontis (with `mid_server`): CIF Scripted REST API, `acn_cif_agent`; no UI login |

ACLs (table level `*` and record operations):

| Tables | read | create / write / delete |
|---|---|---|
| configuration (1.1 – 1.10, 1.13) | viewer, integration | admin |
| `acn_cif_connector`, `acn_cif_connector_property` | viewer, integration | integration |
| `sys_certificate` (field `pem_certificate` of the trust certificates) | integration | – |
| `acn_cif_transaction` | viewer | write: operator; create / delete: admin |
| `acn_cif_error_log` | viewer | create: integration, admin; write / delete: admin |
| `acn_cif_agent` | viewer, integration | create / write: backend_admin, integration; delete: backend_admin |
| `acn_cif_agent_node` | viewer, integration | create / write: integration; delete: admin |
| `acn_cif_node_profile` | viewer, integration | create / write: integration; delete: admin |
| field `paused` of the profile | viewer | write: operator |

No secret value is stored in ServiceNow (D-69). The "Set secret" dialog (role admin, profiles with security level
Standard) is not bound to a column: it sends the value at once over TLS / mTLS to the backend, through an outbound
call whose logging is forced to minimal; the value never appears in transactions, error logs or audit.

---

## 5. Navigation (application menu "CIF")

| Module | Table / target | Roles |
|---|---|---|
| Configuration › Interface Profiles | acn_cif_profile | viewer |
| Configuration › Messages | acn_cif_message | viewer |
| Configuration › Trigger Rules | acn_cif_trigger | viewer |
| Configuration › Transformations | acn_cif_transformation | viewer |
| Configuration › Integration Templates | acn_cif_template | viewer |
| Configuration › Connector Instances | acn_cif_connector_instance | viewer |
| Configuration › Connector Catalog | acn_cif_connector | viewer |
| Operations › Transactions | acn_cif_transaction | viewer |
| Operations › Failed Transactions | acn_cif_transaction, `state=failed` | operator |
| Operations › Error Log | acn_cif_error_log | viewer |
| Operations › Agents | acn_cif_agent | viewer |
| Operations › Agent Nodes | acn_cif_agent_node | viewer |
| Operations › Node Profiles | acn_cif_node_profile | viewer |
| Operations › ECC Queue (CIF) | ecc_queue, `topicINCIF,CIF_IN` | operator |

Related lists: Profile → Connector Instance, Messages, Transactions, Error Log; Connector Instance → Parameters, Headers;
Connector → Connector Properties;
Message → Attributes, Headers, Trigger Rules, Mapping, Transformations, Transactions;
Transformation → Transform Sources;
Transaction → Error Log; Agent → Agent Nodes, Interface Profiles; Agent Node → Node Profiles; Profile → Node Profiles. Forms and lists: platform defaults with the columns above, in this order.

---

## 6. Decisions on the open points

All points raised on this specification are settled: D-25 (secrets, amended by D-69), D-26 (agents and nodes), D-27 (details), D-28 (transform sources), D-31 (heartbeat: node fields, `acn_cif_node_profile`), D-38 (queue scope), D-39 (several backends), D-54 (interface_id), D-55 (paused), D-59 (inbound dedup / ordering / acknowledgement), D-60 (integration templates at message level), D-40 (move of a profile), D-65 (pairing), D-66 (connector catalog and instances), D-67 (files), D-68 (chain depth), D-69 (secrets only on the backend), D-70 (one node per backend), D-71 … D-77 (local connector deployment, feature names, embedded broker, contract version, retention, common connector functions, availability and backup).
The specification can be implemented.
