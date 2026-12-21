# Aerospike JDBC Supported Statements Examples

The following examples demonstrate CRUD operations in SQL using the Aerospike
JDBC driver.

## Table of Contents
- [Concepts](#concepts)
- [INSERT](#insert)
- [SELECT](#select)
- [Aggregate functions](#aggregate-functions)
- [EXPLAIN](#explain)
- [UPDATE](#update)
- [Array Columns](#array-columns)
- [Map Columns](#map-columns)
- [DELETE](#delete)
- [TRUNCATE](#truncate)
- [CREATE INDEX](#create-index)
- [DROP INDEX](#drop-index)
- [Prepared Statements](#prepared-statements)
- [Transactions](#transactions)

## Concepts

Let's assume the namespace does not yet have a table (set) named _port_list_ in
the namespace defined in the JDBC URL. There is no need to repeat the database
(namespace) when it's provided in the connection string.

```sql
SELECT * FROM port_list;
```

| __key<sup>[1](#key)</sup> |
|---------------------------|
| &nbsp;                    |

<sup name="key">1</sup> Aerospike always has a primary key index
on an identifier that isn't one of the bins (columns).

To represent this in SQL, `__key` is a magic column. The Aerospike JDBC driver
stores the key (the _userKey_) with the record only when the `sendKey=true`
connection parameter is set (see [params](params.md)). Each record is addressed by
its _digest_, a hash of the key (see the
[Glossary](https://www.aerospike.com/docs/guide/glossary.html)), whether or not the
key is stored. A query that addresses records by `__key` with `=` or `IN` returns the
requested key in the `__key` column. Other queries return the stored key, or NULL for
records written without `sendKey=true`. See [Filtering by `__key`](#filtering-by-__key)
for how conditions on `__key` are evaluated.

The examples below assume `sendKey=true` and `refuseScan=false`, for example
`jdbc:aerospike:localhost:3000/test?sendKey=true&refuseScan=false`. With the default
`refuseScan=true`, a SELECT that has to scan fails unless a secondary index or a set index
can be used.

Notice that this table is shown even though it does not explicitly exist.
That is because Aerospike is schemaless, with tables (Aerospike _sets_)
created upon insertion of a new row.

For more on the [Aerospike data model](https://www.aerospike.com/docs/architecture/data-model.html)
see the Aerospike documentation.

### Table and column naming
You should be aware of the [known limitations](https://docs.aerospike.com/guide/limitations)
on table (set) and column (bin) names in Aerospike.

> Names can include only Latin lowercase and uppercase letters with no diacritical marks (a-z, A-Z), digits 0-9,
> underscores (_), hyphens (-), and dollar signs ($). This naming guideline is not enforced; however,
> if you do not follow it, some Aerospike features and tools might not function properly.

Table names are limited to 63 characters and column names to 15 characters.

In the JDBC driver it is recommended that you use quotes around table names. For
example

```sql
SELECT * FROM "top-users";
```

## INSERT

Let's add some rows with explicit primary keys:

```sql
INSERT INTO port_list (__key, port, description) VALUES ("ntp", 123, "Network Time Protocol used for time synchronization");
INSERT INTO port_list (__key, port, description) VALUES ("snmp", 161, "Simple Network Management Protocol (SNMP)");
INSERT INTO port_list (__key, port, description) VALUES ("snmptrap", 162, "Simple Network Management Protocol Trap(SNMPTRAP)");
INSERT INTO port_list (__key, port, description) VALUES ("aerospike", 3000, "Aerospike Database");
INSERT INTO port_list (__key, port, description) VALUES ("cloud9ide", 3000, "Cloud9 IDE Server");
INSERT INTO port_list (__key, port, description) VALUES ("ror", 3000, "Ruby on Rails development default");
INSERT INTO port_list (__key, port, description) VALUES ("dis", 3000, "Distributed Interactive Simulation (DIS)");
INSERT INTO port_list (__key, port, description) VALUES ("fcip", 3225, "Fibre Channel over IP (FCIP)");
INSERT INTO port_list (__key, port, description) VALUES ("metasys", 11001, "Johnson Controls Metasys java AC control environment");
```

Multiple rows can be inserted at once:
```sql
INSERT INTO port_list (__key, port, description) VALUES ("memcache", 11211, "Memcached"), ("battlefield2", 16567, "Battlefield 2");
```

As an Aerospike row (_record_) must have a primary key, if none is provided
the JDBC driver will generate a random UUID for it.

```sql
INSERT INTO port_list (port, description) VALUES (47, NULL);
```

## SELECT

A simple query over the rows in the table:

```sql
SELECT * FROM port_list WHERE port < 100;
```

| __key                                | description | port |
|--------------------------------------|-------------|------|
| 05511f2b-4ace-4fc3-93b6-7053a6fe5d8c |             | 47   |

A simple SELECT query with a limit on the number of rows in the result:

```sql
SELECT * FROM port_list WHERE description IS NOT NULL LIMIT 5;
```

Will result in:

| __key        | description                                         | port  |
|--------------|-----------------------------------------------------|-------|
| snmp         | Simple Network Management Protocol (SNMP)           | 161   |
| ntp          | Network Time Protocol used for time synchronization | 123   |
| aerospike    | Aerospike Database                                  | 3000  |
| battlefield2 | Battlefield 2                                       | 16567 |
| cloud9ide    | Cloud9 IDE Server                                   | 3000  |

Query for a specific row using its primary key:

```sql
SELECT * FROM port_list WHERE __key="memcache";
```

| __key    | description | port  |
|----------|-------------|-------|
| memcache | Memcached   | 11211 |

Batch query for rows in a list of primary keys:

```sql
SELECT * FROM port_list WHERE __key IN ("ntp", "ror");
```

| __key | description                                         | port |
|-------|-----------------------------------------------------|------|
| ror   | Ruby on Rails development default                   | 3000 |
| ntp   | Network Time Protocol used for time synchronization | 123  |


### Multiple predicates
Query for rows that satisfy a `WHERE` with more than one predicate

```sql
SELECT * FROM port_list WHERE description="Battlefield 2" AND port=16567;
```

| __key        | description   | port  |
|--------------|---------------|-------|
| battlefield2 | Battlefield 2 | 16567 |

```sql
SELECT * FROM port_list WHERE port=123 OR port=161;
```

| __key | description                                         | port |
|-------|-----------------------------------------------------|------|
| snmp  | Simple Network Management Protocol (SNMP)           | 161  |
| ntp   | Network Time Protocol used for time synchronization | 123  |

```sql
SELECT * FROM port_list WHERE port=3000 AND NOT(description="Aerospike Database");
```

| __key     | description                              | port |
|-----------|------------------------------------------|------|
| cloud9ide | Cloud9 IDE Server                        | 3000 |
| dis       | Distributed Interactive Simulation (DIS) | 3000 |
| ror       | Ruby on Rails development default        | 3000 |

Range queries are done using `BETWEEN`.

```sql
SELECT * FROM port_list WHERE port BETWEEN 100 AND 200;
```

| __key    | description                                         | port |
|----------|-----------------------------------------------------|------|
| snmp     | Simple Network Management Protocol (SNMP)           | 161  |
| snmptrap | Simple Network Management Protocol Trap(SNMPTRAP)   | 162  |
| ntp      | Network Time Protocol used for time synchronization | 123  |

### Filtering by `__key`
A `WHERE` clause that restricts `__key` with `=` or `IN`, alone or combined with other conditions
by `AND`, addresses the records directly by their keys, without a scan. This applies to SELECT,
`SELECT COUNT(*)`, UPDATE and DELETE, and to UPDATE and DELETE in a batch.

```sql
SELECT * FROM port_list WHERE __key IN ("ntp", "snmp", "ror") AND __key <> "ror";
```

| __key | description                                         | port |
|-------|-----------------------------------------------------|------|
| ntp   | Network Time Protocol used for time synchronization | 123  |
| snmp  | Simple Network Management Protocol (SNMP)           | 161  |

```sql
SELECT * FROM port_list WHERE __key IN ("ror", "dis", "ntp") AND (__key = "ror" OR port = 3000);
```

| __key | description                              | port |
|-------|------------------------------------------|------|
| ror   | Ruby on Rails development default        | 3000 |
| dis   | Distributed Interactive Simulation (DIS) | 3000 |

```sql
SELECT COUNT(*) FROM port_list WHERE __key IN ("ntp", "snmp") AND port < 150;
```

| COUNT(*) |
|----------|
| 1        |

* The driver evaluates the other conditions on `__key` for each addressed key itself, also inside
  `NOT` and `OR`: `=`, `<>` and `IN` for any key, and `<`, `<=`, `>`, `>=` and `BETWEEN` for string
  and integer keys. These conditions work without `sendKey=true`. Strings are compared by their
  UTF-8 bytes, as on the server.
* A comparison of the key with a value of another type, such as `__key <> 5` on a string key,
  matches no record.
* The server applies the remaining conditions on bins to each addressed record.
* `__key LIKE` and `__key IS [NOT] NULL` check the key stored with the record. For records written
  without `sendKey=true`, `__key LIKE` and `__key IS NOT NULL` never match and `__key IS NULL` always
  matches.
* A `WHERE` clause that no addressed key can satisfy, such as `__key = 'a' AND __key = 'b'`, reads and
  changes nothing and does not scan the set.
* A key that does not exist or does not match the remaining conditions is skipped. If the read of a key
  fails for another reason, for example an unavailable partition, the statement fails with the result code
  of this key. `SELECT COUNT(*)` throws an `SQLException`. A `SELECT` can return some rows before
  `ResultSet.next()` throws an `AerospikeException`.
* Without an `=` or `IN` restriction on `__key`, for example `WHERE __key > 'a'`,
  `WHERE __key = 'a' OR __key = 'b'` (use `IN` instead) or `WHERE __key = 'a' OR port = 22`, the
  records are not addressed by key. The driver runs a scan or a secondary index query, and the server
  checks the conditions on `__key` against the stored key. For records written without `sendKey=true`,
  these conditions never match, except `__key IS NULL`.

### Secondary Indexes

[Secondary indexes](https://docs.aerospike.com/server/guide/queries)
can be [optionally added](https://docs.aerospike.com/tools/asadm/user_guide/live_cluster_mode_guide#secondary-indexes-1)
to accelerate `BETWEEN` range queries on integer values or equality predicates
on integer or string values. The JDBC driver will create an SI query if a
secondary index is available.

You can use asadm to [add a secondary index](https://docs.aerospike.com/tools/asadm/user_guide/live_cluster_mode_guide#secondary-indexes-1).
```
Admin> enable
Admin+> manage sindex create numeric port-idx ns test set port_list bin port
Admin+> show sindex
~~~~~~Secondary Indexes (2022-05-17 07:12:58 UTC)~~~~~~
   Index|Namespace|      Set| Bin|    Bin|  Index|State
    Name|         |         |    |   Type|   Type|     
port-idx|test     |port_list|port|NUMERIC|DEFAULT|RW  
```

## Aggregate functions
Count the records in the table that don't use port 3000:

```sql
SELECT COUNT(*) FROM port_list WHERE port <> 3000;
```

| COUNT(*) |
|----------|
| 8        |

## EXPLAIN
Explains the way a SELECT query will be executed, including information about the indexes that will be used.

### Result Columns

#### command_type
This states what type of query is being used.

* `key_query` is a read of the records addressed by `__key` with `=` or `IN` (see
  [Filtering by `__key`](#filtering-by-__key)). `count` is the number of addressed keys left after
  the driver evaluates the other conditions on `__key`; it is 0 if no key can match.
* `pi_query` for a scan (AKA primary index query).
* `set_query` is a scan on a set with a set index (AKA set index query).
* `si_query` is any kind of secondary index query (on a bin index or an expression index).
* `info_query` is a query using server statistics to deduce information, such as a `COUNT()`.

#### set_name
Displays the set name. A string or NULL, depending on whether a set name is being used in the query.

#### index_type
Displays the index name or NULL.

#### bin_name
Displays the bin name used by the secondary index or NULL.

#### count
Number of records being accessed, or NULL when it’s unknown. 

#### entries_per_value
If it’s a secondary index, display the `entries_per_bval` metric. Otherwise, it’s 1.

### Single key command
Reading a single record from namespace `test` and set `port_list`.

```sql
EXPLAIN SELECT * FROM port_list WHERE __key="ntp";
command_type | set_name  | index_type    | index_name | bin_name | count | entries_per_value
--------------------------------------------------------------------------------------------
key_query    | port_list | primary_index | NULL       | NULL     | 1     | 1
```

### Batched command
Reading a batch of records from namespace `test` and set `port_list`.

```sql
EXPLAIN SELECT * FROM port_list WHERE __key IN ("ntp", "snmp");
command_type | set_name  | index_type    | index_name | bin_name | count | entries_per_value
--------------------------------------------------------------------------------------------
key_query    | port_list | primary_index | NULL       | NULL     | 2     | 1
```

### Scan (namespace or set without a set index)
Scanning the set `port_list` in namespace `test`, which has no set index. Should return the count of the objects in the namespace.
```sql
EXPLAIN SELECT * FROM port_list;
command_type|set_name |index_type   |index_name|bin_name|count|entries_per_value|
------------+---------+-------------+----------+--------+-----+-----------------+
pi_query    |port_list|primary_index| NULL     | NULL   |  408|                1|
```

Getting a count without filters should use the info query.
```sql
EXPLAIN SELECT COUNT(*) FROM port_list;
command_type|set_name |index_type |index_name|bin_name|count|entries_per_value|
------------+---------+-----------+----------+--------+-----+-----------------+
info_query  |port_list| NULL      | NULL     | NULL   |    0|                0|
```

### Set query (AKA scan with a set index)
Assume there’s a set index on set `offices` in namespace `test`. Should return the count of objects in the set.

```sql
EXPLAIN SELECT * FROM offices;
command_type | set_name | index_type | index_name | bin_name | count | entries_per_value
----------------------------------------------------------------------------------------
set_query    | offices  | set_index  | NULL       | NULL     | 12    | 1      
```

Getting a count of the set `offices`. Should return the count of objects in the set.
```sql
EXPLAIN SELECT COUNT(*) FROM offices WHERE num_employees > 100;
command_type | set_name | index_type | index_name | bin_name | count | entries_per_value
----------------------------------------------------------------------------------------
set_query    | offices  | set_index  | NULL       | NULL     | 12    | 1      
```

### Secondary index query on a bin index

```sql
CREATE INDEX port_idx ON port_list (port);
EXPLAIN SELECT * FROM port_list WHERE port=3000;
command_type | set_name  | index_type | index_name | bin_name | count | entries_per_value
-----------------------------------------------------------------------------------------
si_query     | port_list | bin_index  | port_idx   | port     | 0     | 2
```

## UPDATE
Update a row using its primary key:

```sql
UPDATE port_list SET description="Battlefield 2 and mods" WHERE __key="battlefield2";
SELECT * FROM port_list WHERE __key="battlefield2";
```

| __key        | description            | port  |
|--------------|------------------------|-------|
| battlefield2 | Battlefield 2 and mods | 16567 |

A simple update statement using a non-PK predicate:

```sql
UPDATE port_list SET description="Reserved" WHERE description IS NULL;
SELECT * FROM port_list WHERE port = 47;
```

| __key                                | description | port |
|--------------------------------------|-------------|------|
| 05511f2b-4ace-4fc3-93b6-7053a6fe5d8c | Reserved    | 47   |

A column (bin) can be added to the table using an update statement without a
`WHERE` clause.

```sql
UPDATE port_list SET extra=1;
SELECT * FROM port_list WHERE port <> 47;
```

| __key        | description                                          | extra | port  |
|--------------|------------------------------------------------------|-------|-------|
| snmp         | Simple Network Management Protocol (SNMP)            | 1     | 161   |
| ntp          | Network Time Protocol used for time synchronization  | 1     | 123   |
| aerospike    | Aerospike Database                                   | 1     | 3000  |
| battlefield2 | Battlefield 2 and mods                               | 1     | 16567 |
| cloud9ide    | Cloud9 IDE Server                                    | 1     | 3000  |
| dis          | Distributed Interactive Simulation (DIS)             | 1     | 3000  |
| metasys      | Johnson Controls Metasys java AC control environment | 1     | 11001 |
| fcip         | Fibre Channel over IP (FCIP)                         | 1     | 3225  |
| memcache     | Memcached                                            | 1     | 11211 |
| ror          | Ruby on Rails development default                    | 1     | 3000  |
| snmptrap     | Simple Network Management Protocol Trap(SNMPTRAP)    | 1     | 162   |

Since Aerospike is schemaless, the data browser may need to be refreshed for it
to pick up the new _extra_ column.

Aerospike columns (bins) can be dropped by assigning a `NULL` to them.

```sql
UPDATE port_list SET extra=NULL;
SELECT * FROM port_list WHERE port < 200;
```

| __key                                | description                                         | port |
|--------------------------------------|-----------------------------------------------------|------|
| 05511f2b-4ace-4fc3-93b6-7053a6fe5d8c | Reserved                                            | 47   |
| ntp                                  | Network Time Protocol used for time synchronization | 123  |
| snmp                                 | Simple Network Management Protocol (SNMP)           | 161  |
| snmptrap                             | Simple Network Management Protocol Trap(SNMPTRAP)   | 162  |

## Array Columns
Aerospike List bins are mapped to SQL arrays. You can use the `ARRAY[...]` literal
syntax to insert and update list values.

Insert a row with an array column:

```sql
INSERT INTO port_list (__key, port, description, tags) VALUES ("https", 443, "HTTP over TLS", ARRAY['web', 'secure', 'tls']);
SELECT * FROM port_list WHERE __key="https";
```

| __key | description    | port | tags                    |
|-------|----------------|------|-------------------------|
| https | HTTP over TLS  | 443  | ["web", "secure", "tls"]|

Update the array column:

```sql
UPDATE port_list SET tags=ARRAY['web', 'secure', 'tls', 'default'] WHERE __key="https";
SELECT * FROM port_list WHERE __key="https";
```

| __key | description    | port | tags                               |
|-------|----------------|------|------------------------------------|
| https | HTTP over TLS  | 443  | ["web", "secure", "tls", "default"]|

Remove the array column by setting it to `NULL`:

```sql
UPDATE port_list SET tags=NULL WHERE __key="https";
```

## Map Columns
Aerospike Map bins are returned as `java.util.Map` objects by `ResultSet.getObject()`.
Map values can be written with a `PreparedStatement`:

```java
Map<String, Object> ports = new HashMap<>();
ports.put("tcp", Collections.singletonMap("default", 4333L));
ports.put("tags", Arrays.asList("db", "nosql"));

PreparedStatement ps = connection.prepareStatement(
    "INSERT INTO port_list (__key, port, description, ports) VALUES (?, ?, ?, ?)");
ps.setString(1, "aerospike-tls");
ps.setInt(2, 4333);
ps.setString(3, "Aerospike Database over TLS");
ps.setObject(4, ports);
ps.executeUpdate();
```

By default, `getObject()` returns the `Map` and `getString()` returns its Java `toString()` representation,
which is also what most SQL tools display:

```sql
SELECT ports FROM port_list WHERE __key="aerospike-tls";
```

| ports                                  |
|----------------------------------------|
| {tcp={default=4333}, tags=[db, nosql]} |

Set `mapAsJson=true` in the JDBC URL to return map bins as JSON strings from both `getObject()` and `getString()`:

```
jdbc:aerospike:localhost:3000/test?mapAsJson=true
```

| ports                                          |
|------------------------------------------------|
| {"tcp":{"default":4333},"tags":["db","nosql"]} |

In both modes, key-ordered maps are returned sorted by key. Unordered maps have no guaranteed key order.

When `mapAsJson` is enabled, the map content is converted to JSON as follows:

* JSON object keys are always strings, so **map keys that aren't strings are converted to strings**:
  integer and double keys to their Java string representation (`{1=one}` becomes `{"1":"one"}`,
  a `1.5` key becomes `"1.5"` and a `1e10` key becomes `"1.0E10"`),
  blob (`byte[]`) keys to Base64-encoded strings. Keys that differ only by type (for example, the integer `1`
  and the string `"1"`) produce duplicate JSON keys.
* Blob and HyperLogLog values are converted to Base64-encoded strings.
* GeoJSON values are embedded as JSON objects with their original number formatting.
  GeoJSON text that isn't valid JSON is embedded as a JSON string.
* `NaN` and infinite doubles are converted to the strings `"NaN"`, `"Infinity"` and `"-Infinity"`.
* Integers are written exactly. JSON consumers that parse numbers as doubles (for example, JavaScript)
  may lose precision for values above 2<sup>53</sup>.
* Nested lists and maps are converted recursively.

Other effects of `mapAsJson`:

* `getObject()` returns a `java.lang.String` for map columns, while `ResultSetMetaData.getColumnType()`
  still reports `Types.OTHER`. Do not enable the option if your code casts the result of `getObject()` to `Map`.
* The option affects reads only. Writing a JSON string (for example, by editing the cell in a SQL tool)
  stores a string bin, not a map.

List bins are not affected by this option; see [Array Columns](#array-columns).

## DELETE

Delete rows that match a WHERE condition on a regular column (a bin):

```sql
DELETE FROM port_list WHERE port > 200;
SELECT * FROM port_list;
```

| __key                                | description                                         | port |
|--------------------------------------|-----------------------------------------------------|------|
| 05511f2b-4ace-4fc3-93b6-7053a6fe5d8c | Reserved                                            | 47   |
| snmp                                 | Simple Network Management Protocol (SNMP)           | 161  |
| ntp                                  | Network Time Protocol used for time synchronization | 123  |
| snmptrap                             | Simple Network Management Protocol Trap(SNMPTRAP)   | 162  |

Delete a row by its primary key (the __key column).

```sql
DELETE FROM port_list WHERE __key="snmp";
SELECT COUNT(*) FROM port_list;
```

| COUNT(*) |
|----------|
| 3        |


To delete all the rows in a table:

```sql
DELETE FROM port_list;
SELECT COUNT(*) FROM port_list;
```

| COUNT(*) |
|----------|
| 0        |


## TRUNCATE

The `TRUNCATE TABLE` command is equivalent to a `DELETE` without a `WHERE`
clause.

```sql
TRUNCATE TABLE port_list;

-- is the same as

DELETE FROM port_list;
```

The update count is `0`.

## CREATE INDEX

```sql
CREATE INDEX port_idx ON port_list (port);
```

The update count is `0`.

## DROP INDEX

```sql
DROP INDEX port_idx ON port_list;
```

The update count is `0`.

## Prepared Statements
The JDBC driver supports [PreparedStatement](https://docs.oracle.com/javase/8/docs/api/java/sql/PreparedStatement.html)
with `?` parameter placeholders. Batch INSERT, UPDATE and DELETE operations are also supported
using `addBatch()` and `executeBatch()`.

Each set of parameter values is one row. A `java.util.List` or `java.sql.Array` parameter value is
stored as a list bin; it never expands into several rows.

Parameterized INSERT:

```java
PreparedStatement ps = connection.prepareStatement(
    "INSERT INTO port_list (__key, port, description) VALUES (?, ?, ?)");
ps.setString(1, "ftp");
ps.setInt(2, 21);
ps.setString(3, "File Transfer Protocol");
ps.executeUpdate();
```

Parameterized SELECT by primary key:

```java
PreparedStatement ps = connection.prepareStatement(
    "SELECT * FROM port_list WHERE __key = ?");
ps.setString(1, "ftp");
ResultSet rs = ps.executeQuery();
```

Batch INSERT using `addBatch()` and `executeBatch()`:

```java
PreparedStatement ps = connection.prepareStatement(
    "INSERT INTO port_list (__key, port, description) VALUES (?, ?, ?)");

ps.setString(1, "ssh");
ps.setInt(2, 22);
ps.setString(3, "Secure Shell");
ps.addBatch();

ps.setString(1, "telnet");
ps.setInt(2, 23);
ps.setString(3, "Telnet protocol");
ps.addBatch();

ps.setString(1, "smtp");
ps.setInt(2, 25);
ps.setString(3, "Simple Mail Transfer Protocol");
ps.addBatch();

int[] counts = ps.executeBatch(); // {1, 1, 1}
```

`addBatch()` keeps the parameter values. Set only the values that change. Call `clearParameters()` to reset them.

Batch UPDATE by primary key:

```java
PreparedStatement ps = connection.prepareStatement(
    "UPDATE port_list SET description = ? WHERE __key = ?");

ps.setString(1, "SSH");
ps.setString(2, "ssh");
ps.addBatch();

ps.setString(1, "Unknown");
ps.setString(2, "no-such-port");
ps.addBatch();

int[] counts = ps.executeBatch(); // {1, 0}: the second key does not exist
```

Batch of SQL strings using `Statement.addBatch(String)`:

```java
Statement stmt = connection.createStatement();
stmt.addBatch("INSERT INTO port_list (__key, port) VALUES ('http', 80)");
stmt.addBatch("UPDATE port_list SET description = 'Hypertext' WHERE __key = 'http'");
stmt.addBatch("DELETE FROM port_list WHERE __key = 'telnet'");
int[] counts = stmt.executeBatch(); // {1, 1, 1}
```

Batch execution semantics:
* INSERT statements, and UPDATE/DELETE statements that address records by `__key` with `=` or `IN`
  (see [Filtering by `__key`](#filtering-by-__key)), are sent to the database as Aerospike batch
  requests. Other statements (other UPDATE/DELETE statements, TRUNCATE TABLE, CREATE INDEX,
  DROP INDEX) are executed one by one in order.
  SELECT and EXPLAIN statements cannot be executed in a batch.
* Aerospike Database versions before 6.0 do not support batch writes. On those servers, the driver
  sends a single-record command for each record instead, with the same update counts.
* Commands are applied in order; commands that touch the same key are never reordered.
* The update count of each command is the number of affected records. An UPDATE or DELETE
  of a key that does not exist reports `0`. `TRUNCATE TABLE`, `CREATE INDEX` and `DROP INDEX` report `0`.
* An UPDATE or DELETE by `__key` also applies the remaining WHERE conditions, for example
  `WHERE __key = 'ssh' AND port = 22`. A record that does not match them is not changed and is not
  counted. `executeUpdate()` follows the same rules.
* An INSERT of an existing key fails, as INSERT creates new records only. Set
  `batchSkipDuplicateKeys=true` to report such rows as `0` instead. This applies to `executeBatch()`
  and to `executeUpdate()`.
* Batch writes do not retry by default (`maxRetries=0`), because a retried write can be applied twice.
  The `maxRetries` connection parameter also applies to batch writes.
* All commands are parsed and converted to Aerospike requests before anything is sent. If a command
  cannot be converted, for example an INSERT with fewer values than columns, `executeBatch()` throws an
  `SQLException` and nothing is written.
* The batch continues after a failed command. If any command failed, `executeBatch()` throws a
  `BatchUpdateException`. Its `getUpdateCounts()` contains a count for every command, with
  `Statement.EXECUTE_FAILED` for the failed ones, and `getErrorCode()` returns the Aerospike
  result code, or `-1` (`ResultCode.CLIENT_ERROR`) for an error raised in the driver or the client.
  Writes reported as in doubt in the exception message may have been applied.
* `executeLargeBatch()` is also supported, with the same semantics; on failure, use
  `BatchUpdateException.getLargeUpdateCounts()`.

Errors of `executeUpdate()`: an INSERT, UPDATE or DELETE that fails for at least one record throws an
`SQLException`. The driver tries every record before it throws, unless the whole batch request fails
(for example, a timeout), which is reported as one failure. The SQLState is `23000` for a duplicate key and `HY000`
for any other error. `getErrorCode()` returns the Aerospike result code, and the message states how
many records were written. The cause is the `AerospikeException`. An UPDATE or DELETE of a key that
does not exist, or of a record that does not match the remaining WHERE conditions, returns `0` and
does not throw.

An UPDATE or DELETE that does not address records by `__key` scans the set and writes each record that the
scan returns. If the scan itself fails, for example with a timeout, the statement stops and throws an
`SQLException` with the result code of the scan failure. The records written before the failure stay changed,
and the message states how many were written. So a failed scan UPDATE or DELETE can leave a partial change.

## Statement settings

`executeLargeUpdate()` and `getLargeUpdateCount()` are supported on `Statement` and `PreparedStatement`.
They return the same count as `executeUpdate()` and `getUpdateCount()`, as a `long` value.

`Statement.setQueryTimeout(seconds)` limits each command that the statement sends to the database:
* A positive value sets `totalTimeout` of the policy of the command to this number of seconds. It overrides
  the `totalTimeout` connection parameter and `Connection.setNetworkTimeout()` for this statement.
  The client does not wait longer than `totalTimeout` for a socket read, so a `socketTimeout` that is
  larger than the query timeout is also limited. A smaller `socketTimeout` still applies to each socket read.
  The client default `socketTimeout` is 30 seconds, and writes are not retried by default (`maxRetries=0`).
  So `setQueryTimeout(60)` on a write can still fail with a timeout after 30 seconds. Set `socketTimeout`
  in the connection URL to wait longer.
  `connectTimeout` is not changed, so a connection attempt can take longer than the query timeout.
* `0` (the default) keeps the configured timeouts. A negative value throws `SQLException`.
* The limit applies to the commands of INSERT, UPDATE, DELETE and SELECT statements, to the
  commands of `executeBatch()`, and to TRUNCATE TABLE, CREATE INDEX and DROP INDEX. It applies to each
  command, not to the whole statement. A scan, a secondary index query and a primary key read are one command
  each, so the limit covers the whole scan or query. For a SELECT, the time that the application needs to read the
  `ResultSet` also counts, because the records are streamed while the command runs.
* The helper calls that read the schema or the server information (schema sampling, the set index, the
  record count, the server version, the secondary index list and the index statistics) are not limited.
  Without a query timeout, TRUNCATE TABLE follows `Connection.setNetworkTimeout()`.

If the database reports a timeout (result code 9) while `executeUpdate()`, `executeQuery()` or `execute()` runs, the
method throws `SQLTimeoutException` with SQLState `HY000` and vendor code `9`. The cause is the `AerospikeException`.
This includes an INSERT, an UPDATE or a DELETE (also with a scan), TRUNCATE TABLE, CREATE INDEX, DROP INDEX, and
`SELECT count(*)`. `executeBatch()` throws `BatchUpdateException` with error code `9`.
Writes that time out may have been applied.

`executeQuery()` of a SELECT that streams records (a scan, a secondary index query, or a read by `__key`) returns
before the database has answered. A timeout that happens later is thrown by `ResultSet.next()` as an unchecked
`AerospikeException` with result code `9`, not as `SQLTimeoutException`.

```java
stmt.setQueryTimeout(5); // seconds
stmt.executeUpdate("DELETE FROM port_list WHERE port > 1024");
```

This DELETE scans the set. If the scan times out, the records deleted before the timeout stay deleted, and
the `SQLTimeoutException` message states how many were deleted.

## Transactions
**Note:** Wrapping multiple commands in a transaction requires Aerospike Database version 8.0+. Requires the namespace to be configured up with [`strong-consistency true`](https://aerospike.com/docs/server/operations/configure/consistency).

[JDBC transactions](https://docs.oracle.com/javase/tutorial/jdbc/basics/transactions.html) are started by setting auto-commit to false, which acts as an implicit `BEGIN`. Every subsequent command is part of the transaction until a
commit or rollback are issued. A new transaction begins automatically after either is executed. Switching back to auto-commit will rollback an uncommitted transaction.

All writes run in the transaction. Of the reads, `SELECT` and `SELECT COUNT(*)` that address records by `__key`
(see [Filtering by `__key`](#filtering-by-__key)) run in the transaction, so they see its uncommitted writes.
The records that they read are verified at commit: the commit fails if another client changed one of them.
If the namespace cannot run transactions (a server before 8.0, or a namespace without strong consistency,
which includes every Community Edition namespace), these reads run outside the transaction, so they also work
with auto-commit off.
Scans and secondary index queries do not run in the transaction.

In a data browser like DBeaver, the UI has buttons to control switching the auto-commit on and off, along with commit and rollback buttons.

```sql
-- Switch to manual (begins the transaction)
SELECT * FROM port_list WHERE __key="ntp";
UPDATE port_list SET port=124 where __key="ntp";
UPDATE port_list SET port=162 where __key="snmp";
--COMMIT

--Switch to auto
SELECT * FROM port_list WHERE __key IN ("ntp", "snmp");

-- Switch to manual (begins the transaction)
UPDATE port_list SET port=123 where __key="ntp";
UPDATE port_list SET port=161 where __key="snmp";
--Rollback

-- Switch to auto
SELECT * FROM port_list WHERE __key IN ("ntp", "snmp");

-- Switch to manual (begins the transaction)
UPDATE port_list SET port=123 where __key="ntp";
UPDATE port_list SET port=161 where __key="snmp";
--Commit

-- Switch to auto
SELECT * FROM port_list WHERE __key IN ("ntp", "snmp");
```
