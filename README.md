<p align="center"><img src="res/Pontis-Logo.jpg" alt="Pontis logo" width="160"></p>

<h1 align="center">Pontis</h1>

**Pontis** is an Apache Karaf bundle, built on Apache Camel, that connects a ServiceNow
instance running the **CIF – Common Integration Framework** scoped application (`acn_cif`) with
external systems and services located onprem or in cloud: directory services, databases, ERP,
file and messaging platforms, legacy and mainframe applications, monitoring tools, TM Forum
Open APIs and others.

Together with **CIF**, **Pontis** provides a generic integration layer: new interfaces are
created, or existing ones changed, through configuration in ServiceNow (interface profiles,
parameters, messages, message attributes, trigger rules, mapping and transformations), without
new ServiceNow code or new Karaf routes for every request. There is **no MID Server** in the
design: Pontis is the only component in the client network and plays the role of the agent
towards the instance.

Pontis uses **[SMEasy](../SMEasy)** for the connectivity to the Service Management platform
(ServiceNow, and through SMEasy also BMC Helix in future releases), so routes, connectors and
message processing stay platform-neutral.

> This concept has been born from a past project called ARProxy and CIF developed as a generic
> integration layer for BMC Remedy AR System.

Version: 1.0.1 (in development) · Java 17 · Apache Karaf 4.4.x · Apache Camel 4.x

## Channels and flows

- **Outbound asynchronous**: CIF writes `ecc_queue` output records; Pontis polls and claims
  them over REST, queues them per profile (`cif.<PROFILE>`, ActiveMQ Artemis embedded in the
  node, or Kafka), runs transformation OUT → connector → IN/FAULT and writes the result as an
  `ecc_queue` input record
- **Outbound synchronous**: CIF calls the Pontis HTTPS endpoint `POST
  /pontis/cif/v1/sync/{messageId}` (mTLS + OAuth2/Basic, IP allow-list); the answer returns in
  the same call, without queue or retry
- **Inbound asynchronous**: external systems call `/pontis/receive/{interfaceId}` (REST or
  SOAP) (TMF notifications included); Pontis identifies and transforms the message and writes
  it to `ecc_queue` (topic `CIF_IN`), with an optional answer later
- **Inbound synchronous**: as above, but Pontis calls the CIF Scripted REST API
  (`/api/acn_cif/v1/sync/{messageId}`) and returns the answer to the caller in the same call

Supporting features: configuration cached on the node and reloaded on `/pontis/refresh-config`
without restart; connectors `http` (REST and SOAP) and `tmf` in the base feature, and `jdbc`,
`ldap`, `ssh`, `sftp`, `jms`, `kafka`, `odata`, `graphql`, `salesforce`, `mail`, one bundle and
one feature (`pontis-<name>`) each, published to CIF as a catalog and configured from CIF; XSLT
2.0/3.0 (Saxon-HE) and JSONata transformations; outbound HTTP/SOCKS proxy; Basic, OAuth2, API
key and mTLS authentication; a simulator mode; pairing of a backend with one instance; secrets
kept only in the local encrypted store of the backend (set from CIF over TLS, or with
`acn:secret-set` at security level High), never in ServiceNow; and a heartbeat record in
ServiceNow.

## Build

The project is built with Apache Ant, like SMEasy (the Ant of IntelliJ IDEA is enough; from a
terminal: `java -cp "/Applications/IntelliJ IDEA.app/Contents/plugins/gradle-plugin/lib/ant/*"
org.apache.tools.ant.Main <target>`):

```
ant 3.0.Bin             # compile and build the bundles (pontis.jar, pontis-connector-*.jar)
ant 4.0.Test            # run the unit tests
ant 5.0.Docs            # javadoc (docs/api), PDF manuals of doc/*.md (Chrome, chrome.path)
ant 6.0.Dist            # distribution: bundle, Karaf feature repository and kar, zip archive
ant 7.0.Deploy          # SMEasy and Pontis kars into the Karaf of deployment.path
ant 1.1.Libs-SMEasy     # refresh libs/smeasy from the SMEasy build in ../SMEasy
```

Product name, version and compiler settings are in `core.properties`; third-party jars are in
`libs/`, none of them inside a bundle:

- `libs/osgi`: APIs of the Pontis bundle, provided by Karaf, Camel and Artemis at run time,
  needed only to compile
- `libs/connectors/<name>`: Libraries of one connector only (jdbc, mail, kafka, ssh, sftp), on
  the compile classpath of that connector bundle alone: a connector cannot use the library of
  another one without the build failing; they come from the feature of the connector at run
  time (HikariCP is also copied into the kar)
- `libs/connectors/jdbc/drivers`: Oracle JDBC driver, for demonstration only, never in the kar
  and never on a compile classpath (loaded by class name) – see its `README.txt`
- `libs/smeasy`: SMEasy bundles
- `libs/tools`: Build and test tools; `libs/tools/artemis` and `libs/tools/camel`: test
  classpath only

## First start of a node

1. Put the server certificate of the node in `etc/keystores/pontis-server.p12` (PKCS12) and
   start Karaf with the master key of the local store in `ACN_SECRETS_KEY`.
2. `acn:secret-set ssl.keystore.password`: the HTTPS listener starts on `listen.port` (4569)
   under `/pontis`.
3. Set `encryption.enabled = true` in `etc/org.apache.karaf.jaas.cfg` (the realm then hashes
   its passwords) and restart Karaf, then `acn:broker-account`: creates the broker account of
   Pontis (random password in the local store). The feature cannot set it for you.
4. `acn:pairing-code --instance https://<instance>.service-now.com` and enter the code in CIF;
   the pairing writes the instance into `etc/com.acn.pontis.cfg` and the credentials into the
   local store.
5. `acn:config-info` shows the state of the node, of the listener, of the asynchronous channel
   and of each profile route.

## Upgrade of a node

In a maintenance window: asynchronous messages wait in the ECC Queue, synchronous calls get 503
for a few seconds. Checked on a spike node: the switch takes about 6 s, a call in progress ends
before the old version stops.

1. Backup `etc/com.acn.pontis.cfg`, `etc/com.acn.pontis.secrets.cfg`, `etc/keystores/`,
   `etc/artemis.xml` and the `data/` folder (Artemis journal, `data/pontis/idempotency`); the
   master key is kept apart.
2. `kar:install file:/path/to/pontis-<new>.kar`: adds the new feature repository, installs
   nothing yet.
3. `feature:install -t -v -u pontis/<new>`: simulation; the only change must be the Pontis
   bundle (and the connector bundles of the same version), the broker must not be refreshed.
4. `feature:install -u pontis/<new>`: the channel stops after the calls in progress (up to the
   longest `send_timeout` + 15 s, at least 45 s), the new version starts with the same
   configuration, secrets and queues.
5. Check `acn:config-info` (node, listener, channel, routes) and the version in the heartbeat
   of the node in CIF.
6. When the new version is accepted: `kar:uninstall pontis-<old>`. Never uninstall the kar of
   the running version: its features would be removed with the broker running (blocked
   resolution, found in M2).

Rollback: `feature:install -u pontis/<old>` while the old kar is still installed.
`etc/artemis.xml` is written only when missing: changes of a new version are described in the
changelog and merged by hand. After a `bundle:update` of the Pontis bundle alone (development),
run `bundle:refresh`.

## Documentation

- [`doc/INSTALL.md`](doc/INSTALL.md) – installation of a node: Karaf, the Pontis bundle, the
  connectors and their first configuration (also `docs/INSTALL.pdf` of the distribution)
- `doc/CIF ServiceNow Karaf - Concept and LLD.docx` – concept and low level design (source of
  truth)
- `doc/CIF ServiceNow Karaf - Connectors LLD.docx` – design of the connectors: settings,
  operations, errors and connectivity tests of each connector
- `doc/resources/` – sources of the LLD diagrams and mockups
- [`res/CIF/API.md`](res/CIF/API.md) – API contracts between CIF and Pontis: the CIF REST API
  and the Pontis management API, with their payloads
- [`res/CIF/DATA-MODEL.md`](res/CIF/DATA-MODEL.md) – data model of the CIF application: tables,
  fields, indexes, roles and navigation

- [`changelog.txt`](changelog.txt)

## Resources

- [`res/CIF/`](res/CIF) – the CIF side: API contracts, data model, JSON schema of the canonical
  envelope (`envelope.schema.json`) and the update sets of the CIF application (`updatesets/`)
- [`res/conf/`](res/conf) – configuration templates of a node (`com.acn.pontis.cfg.example`,
  `com.acn.pontis.secrets.cfg.example`), copied to `etc/` of the distribution
- [`res/karaf/`](res/karaf) – feature repository of Pontis and its connectors (`features.xml`)
  and the configuration of the embedded Artemis broker (`artemis.xml`)

## License

GNU Lesser General Public License, version 2.1 or (at your option) any later version; see
[`LICENSE.txt`](LICENSE.txt). Third-party libraries of the distribution and their licenses:
[`THIRD-PARTY.txt`](THIRD-PARTY.txt).
