# Installing Pontis

This guide installs a Pontis node: an Apache Karaf environment, the Pontis bundle (feature
`pontis`) and the connector bundles (features `pontis-<connector>`), with the first
configuration each of them needs. Upgrading a node that runs already is described in
[README.md](../README.md#upgrade-of-a-node).

Commands prefixed with `karaf@root()>` run in the Karaf console. The other commands run in the
shell of the server. `<version>` is the Pontis version, for example `1.0.1`.

## 1. Requirements

- **Java**: OpenJDK 17 (`JAVA_HOME` set for Karaf)
- **Apache Karaf**: 4.4.x (tested with 4.4.13), Felix framework
- **SMEasy**: the kar of the SMEasy version named in `core.properties` (`smeasy-<version>.kar`)
- **ServiceNow**: an instance with the CIF application installed (`res/CIF/updatesets`), and an
  ECC agent created in CIF (Operations > Agents) for this backend
- **Network, outbound**: HTTPS to the instance; HTTPS to Maven Central (`repo1.maven.org`) at
  installation time, for the Camel and Artemis features, unless a Maven mirror or an offline
  repository is configured in `etc/org.ops4j.pax.url.mvn.cfg`
- **Network, inbound**: port `4569` (HTTPS listener, `/pontis`) from the instance and from the
  external systems that call Pontis
- **Local only**: `61616` (embedded Artemis broker, bound to `127.0.0.1`), `8101` (Karaf SSH
  console)

## 2. Build the distribution

```
ant 6.0.Dist
```

The output is in `.out/dist/pontis/`:

- `karaf/pontis-<version>.kar`: Feature repository, Pontis bundle and every connector bundle,
  in Maven layout: no Maven repository is needed for them
- `libs/pontis.jar`, `libs/pontis-connector-<name>.jar`: The same bundles, for development
  (`bundle:update`)
- `etc/*.example`: Examples of the node configuration and of the local secrets store

The SMEasy kar comes from the SMEasy build (`../SMEasy`,
`.out/dist/smeasy/conf/karaf/smeasy-<version>.kar`).

## 3. Prepare Karaf

1. Unpack Apache Karaf, for example in `/opt/karaf`. The service user of Karaf owns the folder;
   every path below is relative to it.
2. **Console user.** Karaf 4.4 ships without an active user: in `etc/users.properties`
   uncomment the `karaf` user and the `admingroup` line, then set a strong password.
   `bin/client` and the SSH console need this user; the local console (`bin/karaf`) does not.
3. **Hashed passwords.** Set `encryption.enabled = true` in `etc/org.apache.karaf.jaas.cfg`.
   The JAAS realm then hashes the passwords of `etc/users.properties` at the next start. The
   broker account of Pontis (step 5.5) cannot be created without it.
4. **Master key of the local secrets store.** Generate a key of at least 32 characters, for
   example with `openssl rand -base64 48`. Pontis reads it from the environment variable
   `ACN_SECRETS_KEY` of the Karaf process.
   - Keep it outside the Karaf folder, never in Git and never in a backup sent outside the
     client network.
   - Give it to the process through the secret mechanism of the platform (service manager,
     vault). Do not put it in `bin/setenv` or in another file of the Karaf folder.
   - Losing it means setting every local secret again.
5. Start Karaf with the key in its environment:

   ```
   ACN_SECRETS_KEY="<master key>" bin/start
   bin/client                       # console, user of step 2
   ```

## 4. Install Pontis

```
karaf@root()> kar:install file:/path/to/smeasy-<smeasy version>.kar
karaf@root()> kar:install file:/path/to/pontis-<version>.kar
karaf@root()> feature:install pontis
karaf@root()> bundle:list -s | grep -i pontis
```

- `kar:install` only adds the feature repositories (the kars are built with
  `Karaf-Feature-Start = false`). Copying the kar files into `deploy/` has the same effect.
- `feature:install pontis` installs the Pontis bundle with what every node needs: SMEasy, Camel
  core, the HTTPS listener, the HTTP client, Jackson, Saxon-HE, JSONata, Jasypt and the
  embedded ActiveMQ Artemis broker.
- The feature writes `etc/artemis.xml` only when it is missing: one CORE acceptor on
  `127.0.0.1:61616`, users from the Karaf JAAS realm. An upgrade keeps local changes.
- `com.acn.pontis` must be `Active`. Until the configuration below is complete, the log of the
  node (`data/log/karaf.log`) says what is missing; it never shows a secret.

## 5. First configuration of the node

1. **Node configuration.** Copy `etc/com.acn.pontis.cfg.example` of the distribution to
   `etc/com.acn.pontis.cfg`. Every key is described in the file. At least:
   - `sn.agent`: the ECC agent created in CIF for this backend (for example `karaf.dc1`);
   - `cif.scope`: `acn_cif`, or `x_<prefix>_acn_cif` on a developer instance;
   - `listen.port` (4569) and `listen.publicUrl` when the external systems reach the node
     through a reverse proxy or a load balancer.

   Changes are applied without a restart; a configuration with errors is refused and the node
   keeps the previous one. Never write a secret in this file: secrets go into the local store
   (`acn:secret-set`).

2. **Server certificate of the listener.** A PKCS12 keystore in
   `etc/keystores/pontis-server.p12` (`ssl.keystore`), with the certificate of the node signed
   by the CA of the client. For a test node, a self-signed one is enough:

   ```
   keytool -genkeypair -alias pontis -keyalg EC -groupname secp256r1 -validity 825 \
     -dname "CN=pontis-dc1.client.com" -ext "SAN=dns:pontis-dc1.client.com" \
     -storetype PKCS12 -keystore etc/keystores/pontis-server.p12
   ```

3. **Password of the keystore** in the local store. The value is asked without echo, never on
   the command line:

   ```
   karaf@root()> acn:secret-set ssl.keystore.password
   ```

   The HTTPS listener starts on `listen.port` under `/pontis`.

4. **Optional client CAs.** External systems that authenticate with their own certificates need
   `ssl.truststore = etc/keystores/client-ca.p12` and `acn:secret-set ssl.truststore.password`.
   The certificate of the paired instance is always trusted.

5. **Broker account of Pontis.** After the restart of step 3.3:

   ```
   karaf@root()> acn:broker-account
   ```

   This creates the JAAS user `pontis` with the role `pontis`, with a random password kept in
   the local store (`jms.password`).

6. **Pairing with the instance.** The code is bound to the instance URL and can be used once:

   ```
   karaf@root()> acn:pairing-code --instance https://<instance>.service-now.com
   ```

   Enter the code in CIF, on the agent of the backend. A node already paired needs `--force`.
   The pairing writes `sn.instanceUrl` and `cif.instanceId` into `etc/com.acn.pontis.cfg` and
   the credentials of Pontis into the local store (`sn.password` or `sn.oauth.clientSecret`,
   `auth.system.password`). `acn:pairing-info` shows the state.

7. **Check.**

   ```
   karaf@root()> acn:config-info     # node, listener, asynchronous channel, profiles, routes
   karaf@root()> acn:secret-check    # the credentials of Pontis resolve (values never shown)
   ```

   The node now sends its heartbeat (`heartbeat.interval`), loads the profiles of its backend
   from CIF and publishes its connector catalog.

The local store `etc/com.acn.pontis.secrets.cfg` is written only by Pontis: mode 600, values
`ENC(...)`. Never copy it into Git or into a package. Every node of a backend needs the same
aliases.

## 6. Connectors

Connectors are installed locally, one feature each. Install only the ones the
profiles of the backend use:

```
karaf@root()> feature:install pontis-ldap pontis-sftp
karaf@root()> feature:list -i | grep pontis
```

When a connector bundle starts, the node publishes its updated catalog to CIF. The CIF
administrator then creates the connector instance of a profile and sets its settings. A secret
setting of a profile holds either the value set from CIF (`security_level` Standard) or a
`karaf:<alias>` reference to the local store. At security level High, only references are
allowed:

```
karaf@root()> acn:secret-set <interface_id>.<setting>     # e.g. crm.outbound.oauth.privateKey
karaf@root()> acn:secret-check --profile <interface_id>  # its karaf: references resolve
```

The built-in `http` (REST, SOAP) and `tmf` connectors come with the feature `pontis`.

- `pontis-jdbc` (Databases (JDBC, pooled)): A JDBC driver bundle exporting the driver package.
  The Oracle driver of the feature is for demonstration only (`libs/jdbc` of the distribution,
  copied into `system/` by `ant 7.0.Deploy`). Install other drivers with `bundle:install` (for
  example `wrap:mvn:...`) or by copying them into `deploy/`.
- `pontis-ldap` (LDAP, Active Directory): None. The trusted certificate of an LDAPS server is a
  setting of the instance in CIF.
- `pontis-ssh` (Approved scripts over SSH): The script catalog: files
  `etc/pontis/scripts/<id>.sh` or `<id>.ps1`, owned by the Karaf administrator, readable by the
  Karaf service user and by nobody else. CIF only names a script and never sends a command. The
  host key of the server (`ssh.hostKey`) is mandatory: there is no trust on first use.
- `pontis-sftp` (Files, polled directories): None. The host key (`sftp.hostKey`) is mandatory,
  as for ssh.
- `pontis-jms` (External ActiveMQ Artemis brokers): None. This is not the embedded broker of
  the node.
- `pontis-kafka` (Kafka records, and the Kafka transport of the profile queues): Connector:
  none. Transport (profiles with `transport = kafka`): in `etc/com.acn.pontis.cfg` set
  `kafka.bootstrapServers`, `kafka.security` and, with SASL, `kafka.sasl.mechanism` and
  `kafka.username`. Then `acn:secret-set kafka.password`, and a PEM file of the trusted
  certificates under `etc/` (`kafka.trustCertificate`). Retries and dead letters of these
  profiles stay on the embedded broker.
- `pontis-odata` (OData v4 (SAP Gateway, Dynamics)): None (uses the http transport).
- `pontis-graphql` (GraphQL APIs): None (uses the http transport).
- `pontis-salesforce` (Salesforce REST, Bulk API 2.0, Change Data Capture, Platform Events):
  None. The private key of the JWT bearer login is a secret (`outbound.oauth.privateKey`). The
  last delivered event of each stream subscription is kept in the data folder of the bundle:
  back up `data/` to keep it across a reinstallation.
- `pontis-mail` (SMTP, IMAP mailboxes): None. The archive and error folders of a polled mailbox
  are created when missing.

**Client certificates (mutual TLS towards an external system).** Store the key in
`etc/keystores/<interface_id>.p12` and its password with `acn:secret-set
<interface_id>.keystore.password`.

**Connectivity test.** After the instance is configured in CIF, its connectivity test (from
CIF, management API `POST /pontis/cif/v1/test/{interfaceId}`) runs the connection steps of the
connector on the node, with the real settings, secrets, proxy and certificates, and returns
each step.

## 7. Development deployment

For a development Karaf on the same machine, `deployment.path` in `build.properties` names its
home (the folder with `bin/karaf`):

```
ant 7.0.Deploy
karaf@root()> feature:install pontis pontis-<connector> ...
```

`7.0.Deploy` builds the distribution and copies into the Karaf home:

- the SMEasy kar of the version in `../SMEasy/core.properties` and the Pontis kar, with every
  connector, into `deploy/`; when the SMEasy kar is missing, SMEasy is built first;
- the `*.example` files into `etc/`, and `etc/com.acn.pontis.cfg` only when it does not exist;
  the secrets store and the keystores are never touched;
- the Oracle driver of the demonstration into `system/`, the local Maven repository of Karaf,
  where the feature `pontis-jdbc` finds it.

To replace a bundle in a running node:

```
karaf@root()> bundle:update <id> file:/path/to/.out/dist/pontis/libs/pontis.jar
karaf@root()> bundle:refresh <id>
```

Always run `bundle:refresh` after updating the Pontis bundle alone. Update a connector
bundle the same way, with its own jar.

## 8. Backup and troubleshooting

**Back up, per node:**
- `etc/com.acn.pontis.cfg`, `etc/com.acn.pontis.secrets.cfg`, `etc/keystores/`,
  `etc/artemis.xml`, `etc/pontis/`;
- the `data/` folder: the Artemis journal, the idempotency store and the stream positions.

Keep the master key apart from the backup.

- **Listener not started**: `ssl.keystore` exists and `acn:secret-set ssl.keystore.password`
  was run; `acn:config-info` shows the reason
- **Asynchronous channel stopped, broker refused**: `encryption.enabled = true` in
  `etc/org.apache.karaf.jaas.cfg`, Karaf restarted, `acn:broker-account` run
- **Secrets cannot be read**: `ACN_SECRETS_KEY` missing or different from the key that wrote
  the store
- **Node not paired**: `acn:pairing-info`; a new `acn:pairing-code` for the same instance URL
- **A connector is missing in CIF**: `feature:list -i`: its feature is installed and its bundle
  is `Active`, and the catalog was published (log of the node)
- **A profile is "transport kafka not available on this node"**: Feature `pontis-kafka` not
  installed
