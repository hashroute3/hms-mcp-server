# Security policy

## Supported versions

Security fixes go into the latest release only.

## Reporting a vulnerability

Please report vulnerabilities privately through GitHub:
**Security → Report a vulnerability** on this repository
(https://github.com/hashroute3/hms-mcp-server/security/advisories/new).
Please don't open a public issue for them.

You can expect a reply within a week. Once a fix is released, the advisory is
published with credit to the reporter unless you'd rather stay anonymous.

## Scope

This server is read-only by design. The following count as vulnerabilities:

- any way for a tool call to change metastore state (create, alter, drop,
  grant, lock, or any other write);
- a way to make the server leak something it should not, such as
  credentials from its environment or configuration;
- unbounded responses or memory use that a single tool call can trigger
  despite the documented limits;
- crashes or hangs caused by a malicious metastore response.

Out of scope: data the metastore itself chooses to return. The server
applies no authorisation of its own; it shows what the metastore lets an
unauthenticated Thrift client read. Restrict access to the metastore, and
to this server, accordingly.
