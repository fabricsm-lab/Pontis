JDBC drivers of the Pontis JDBC connector (pontis-jdbc)

Included: Oracle ojdbc11-*.jar (Oracle Free Use Terms, see ojdbc11-LICENSE.txt), unmodified.

DISCLAIMER
The Oracle JDBC driver is proprietary software of Oracle Corporation. It is included for testing and demonstration
purposes only: it is not covered by the Pontis license and it is never put in the Pontis kar. For any other use, take
the driver of your own licensed installation (same version line) or from Maven Central
(com.oracle.database.jdbc:ojdbc11) and replace this jar.

Installation in Karaf: 7.0.Deploy copies the jar into the Karaf system repository as
   system/com/oracle/database/jdbc/ojdbc11/<version>/ojdbc11-<version>.jar
then "feature:install pontis-jdbc" wraps it as a bundle. Other databases (SQL Server, PostgreSQL, MySQL,
IBM DB2): install their driver the same way, under their own license.
