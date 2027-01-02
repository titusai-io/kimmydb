# Changelog

Notable changes, for people upgrading. Hand-written, deliberately: the commit
log records how the work happened, this records what an operator or client
author needs to know, and the two are different documents (ADR-063 covers the
mechanics — the release workflow lifts the matching section below into the
GitHub Release notes when a `v*` tag is pushed).

Versioning follows the pre-1.0 policy in
[docs/compatibility.md](docs/compatibility.md): a `0.MINOR` bump may carry
breaking changes and says so here; a `0.x.PATCH` bump never does.

## Unreleased

### Added

- **A member says for whom it waits before it drops the dead lives of documents that are made and deleted over and over ([ADR-321](docs/decisions.md#adr-321--a-document-that-is-made-and-deleted-over-and-over-keeps-its-deletes-and-not-its-dead-lives)).** `GET /v1/topology` names the nodes and the reason in `spentLivesWaitFor`, and the metric `kimmy_spent_lives_waits_for` counts them. Until now a node that was gone for good, and still counted, showed in nothing but the size of such documents.

### Changed

- **The MCP endpoint answers `400` to a request that carries `Mcp-Session-Id` or `MCP-Protocol-Version` more than once** (`rmcp` 3.16), also when both say the same. It took the first of them before, and a proxy that took another would have sent the request elsewhere. Each header has one value in the protocol, so no client that keeps to it sees a change.

### Fixed

- **An index with a very long value in its `partialFilterExpression` is built in seconds, not in minutes, and holds up nobody.** A filter such as `{"a": [...]}` with 200,000 elements was read again, and its value copied, for every document of the collection, all of it in the turn of the one writer: over 5,000 documents that took 247 s, and every other write that came meanwhile waited or was refused after 30 s. It is read once now, and no value of it is copied: 1.5 s, and the longest wait of another write 0.3 s. A build with a filter that names many fields asks only about the ones that a document has, and a write to a collection with such an index does not copy the filter's values either. What an index holds has not changed. An index build still walks its collection in one turn of the writer, about a second for 200,000 small documents.
- **An upsert that creates a document with very many fields no longer holds up every other write.** In a collection with the merge policy `field`, one whose filter or update named 900 paths of 99 names each took 7 to 12 s, all of it in the turn of the one writer. It takes about 1.5 s now, and another write waits about 0.3 s for it: an upsert whose paths take more than 64 KiB is made ready before its turn, also one with an `$inc` beside other fields (0.2 s where it was 7.5 s). One is still made in its turn: where a deleted document has the same `_id`, another write waits about 1.4 s, where it was 6.5 s. So is one that comes while another write needs so much memory that there is not enough for both. What it stores has not changed. An update of all the fields of such a document still has the writer for as long as it takes, about 2 s where it was 5 s. ([ADR-325](docs/decisions.md#adr-325--an-upsert-of-many-fields-is-made-before-it-has-the-writer))
- **Many answers that a client does not read do not end a member any more.** 1,000 pages of 1 MB, asked for on two HTTP/2 connections and not read, ended one with 1 GiB of memory, and so did 1,000 single documents of 1 MB, or 240 of 16 MB even when the client read them. Answers of more than 64 KiB have a bound for each connection now, and one for all: 21 and 84 MiB with 1 GiB, 69 and 276 MiB with 2 GiB. A large read past it waits and is not refused. A read whose answer is small does not wait for large ones, also where it has to scan and as the MCP `find`: without room it is made as a small one, and only one that turns out larger waits and is made again. What it holds beside its answer, a sort above all, is charged to the memory for pages past 1 MiB, and can wait for that. Answers from 12 to 64 KiB have a bound to themselves, 42 MiB with 1 GiB of memory, since 500 of them on each of 29 connections took all of the memory too. There a connection waits only for what it has not read itself. What is still not bounded is how many requests wait: 75,000 of them at one time end a member with 1 GiB. **An answer of more than 64 KiB that its client has not read for 30 s can be ended** when others wait for the room. That was so for pages of more than 1 MiB only ([ADR-326](docs/decisions.md#adr-326--what-waits-to-be-sent-has-a-bound-for-each-connection)).
- **Many watches that resume at the same moment over large documents do not end a member any more.** 100 of them over 1,000 documents of 1 MB ended one with 1 GB of memory. Streams that are behind take turns now, as many at one time as there are processors, and fewer on a member with little memory. None is refused, and a client that does not read holds nobody up. Clients that ask for `full_document` and do not read need memory for one document each, and no longer for another 4 MiB in the system: 200 of them over documents of 1 MB leave such a member alive with 842 MB, where 100 ended it ([ADR-327](docs/decisions.md#adr-327--streams-that-are-behind-take-turns), [ADR-333](docs/decisions.md#adr-333--what-the-system-keeps-for-a-client-that-does-not-read)).
- **Vectors of one document that are written at the same time are not refused as if the document were missing.** Of 800 puts by 16 clients of the vectors of one document, 247 were answered `503 document_not_here`, though the member held the document all the time. The same went for an item of `vectors/bulk`, which took the whole batch with it, and for a put beside a change of the document. Such a put is stored after the one that went past it now. In a collection that the server embeds, one whose text changed in between is answered `200` and leaves the server's vectors of the new text. `503 document_not_here` keeps its meaning: this member does not have that version of the document yet ([ADR-328](docs/decisions.md#adr-328--a-put-of-vectors-that-another-went-past-is-made-again-under-the-writer)).
- **A small answer does not wait for all of the large ones beside it on an HTTP/2 connection.** Where a client takes frames of up to 1 MiB, a document read by its `_id` went out whole in one turn, and a small `find` beside 150 of 1 MB on a link of 40 MB/s waited 2.8 to 5.3 s. An answer goes out in pieces of 64 KiB now, whatever route it comes from, and the small one takes 0.7 s ([ADR-329](docs/decisions.md#adr-329--an-answer-over-http2-has-no-more-of-a-turn-than-64-kib)).
- **A repair no longer holds up what a member writes meanwhile ([ADR-324](docs/decisions.md#adr-324--a-repair-of-a-count-does-not-hold-up-what-is-new)).** Where two members differ in the number of documents of a collection, one replays the oplog of the other from the start of that collection. Until it was through, nothing new came from that member, 44 s for 38,500 entries in one case, and `kimmy_replication_lag_seconds` rose with it. Now each round takes what is new first and then a part of the repair, and a repair ends although the other member goes on writing. The same holds for a repair that takes the snapshot of a collection.
- **A member that is behind for a few seconds is no longer taken for one that has stopped ([ADR-324](docs/decisions.md#adr-324--a-repair-of-a-count-does-not-hold-up-what-is-new)).** Its peers counted three contacts without progress, which with `cluster.sync_interval_secs = 1` are three seconds, so an index build was enough for a finding in `kimmy_sync_divergent_collections` and a repair that had nothing to repair. It takes a minute as well now. A member that applies a batch or builds an index for more than a minute can still be taken for stopped, but the repair that follows no longer delays what it writes. And a repair whose two members turn out to hold the same documents ends early, with the `INFO` line `repair ended early`.
- **Many open change streams with very long filters, or a few webhooks with one, no longer end a member ([ADR-330](docs/decisions.md#adr-330--the-filters-that-are-kept-do-not-end-a-member)).** A filter takes far more memory than its text, for as long as the stream is open or the webhook registered. 200 streams that each filter by 32,000 numbers took 950 MB, and three webhooks with a filter of 1.9 MB ended a member with 1 GiB, which then ended again at every start. The filters of all open streams have a share of the member's memory now, and those of all webhooks another: 56 and 28 MiB with 1 GiB, 184 and 92 MiB with 2 GiB, 400 and 200 MiB with 4 GiB. One that finds no room is refused with `503 timeout` and `retry: wait`, and one that is larger than the share with `413 payload_too_large`, also a webhook that had it before: such a webhook can be given a smaller filter that fits, or be removed. What reads a webhook with a very large filter waits for room on a small member: a change to it, a listing of its collection, a registration or change that sends a large filter, and the delivery pass. One that waits longer than the request may take is answered `503 timeout` and can be sent again. Listing such webhooks and counting them, for the cap on semantic subscriptions and for `/metrics`, no longer decode their filters; removing one decodes it once. Many registrations or changes at one time keep a member from answering other requests less than before. A registration whose body cannot be decoded can now be removed by its id (one whose storage envelope itself cannot be read still fails with `500`). Filters under 16 KiB, a list of some 120 numbers, are never refused for this. **If you have many streams with longer filters, count them before you upgrade:** with lists of 500 numbers, which take 64 KiB each, 896 streams fit on a member with 1 GiB, 2,944 with 2 GiB and 6,400 with 4 GiB, and more than that ran before. Where they do not fit, spread them over the members, give the members more memory, or read all events and choose from them in the client ([how to count](docs/operations.md#memory-of-the-filters-that-are-kept)). A member that holds too many large webhooks already starts, serves, and delivers all of their events, the ones it has no room for more slowly.
- **A dense body takes less than half of the memory it took ([ADR-331](docs/decisions.md#adr-331--a-body-is-in-memory-in-one-form-at-a-time)).** 1.9 MB of very small lists took 520 MB as a filter and 980 MB as an update, and one of them could end a member with 1 GiB that was under load. Now it is 240 and 370 MB, and more requests with large bodies run beside each other. 32 bodies of 2 MB that came in chunks of one byte took 1.4 GB, and now what they are long. The body of a login may have 64 KiB, and a longer one is answered `413`.
- **Large bodies on a thousand connections take less of a member's memory ([ADR-332](docs/decisions.md#adr-332--one-read-of-a-connection-brings-at-most-64-kib)).** The HTTP server's read buffer of each connection grew to some 400 KiB, and stops at 128 KiB now, because one read brings at most 64 KiB. With 1 GiB and 200,000 documents, a thousand connections that had each sent a large body and then all sent the next at once ended a member in none of three runs, and ended 0.76.0. Not every such moment is stood: a thousand large filters that begin at once ended one of three runs.
- **Very large updates beside large bodies end a member with 1 GiB of memory much less often ([ADR-334](docs/decisions.md#adr-334--a-small-member-holds-less-for-its-file-and-very-large-updates-share-the-memory-of-the-bodies)).** The update of a very large document by its `_id` now takes its memory from the account of the bodies of requests as well, three quarters of it at most, before it waits for the writer, so the two together have a bound. An update whose own body has a share of that account takes nothing more. And up to 256 MiB of the database file were held in memory until the disk had them, whatever memory the member had. It is an eighth of the memory now, 128 MiB with 1 GiB, and nothing changes from 2 GiB up. What that frees is given to no request. And what the page cache has evicted, or a large request has freed, is given back also while the threads that had it are idle: a member with 1 GiB held up to 535 MB with nothing to do, and holds 376 now. On a slow disk such a member ended in 14 of 18 runs before, and in none of 11 now. Where the disk is slow, the writers of such a member wait for it sooner. The startup log says the figure (`database file memory: ..`).
- **A TTL expiry no longer deletes an acknowledged newer write that had not arrived yet, and members that were all marked by snapshot pulls no longer stay marked for good ([ADR-335](docs/decisions.md#adr-335--an-expiry-ends-only-the-version-it-saw)).** An expiry now names the version it was decided on, under both `document` and `field` merge policies, once every member in the cluster can read it (as with spent lives in [ADR-321](docs/decisions.md#adr-321--a-document-that-is-made-and-deleted-over-and-over-keeps-its-deletes-and-not-its-dead-lives)). A newer write that the expiring member had not seen survives on every member when they meet. And once every member can read the form, a member marked `snapshot` clears its mark when no member it knows of is ahead of it, each was reached within the wait, and none is marked `restored` or `seeded_empty`; an absent member stops counting only once its last write is older than `storage.tombstone_retention_secs`, it has been neither listed nor reached for that long, and this member held all it last served.

### Upgrade notes

- **No single member goes back to 0.76.0** once the upgrade has begun. To go back, put the data directories that were set aside before the upgrade back on all members, and start 0.76.0 on all of them.

## 0.76.0 - 2026-12-29

Many requests that could end a node are refused or bounded now, a write that could never be sent to the other members is refused, and a peer keeps up with a bulk load. What needs more memory than a member has is refused, and the bounds follow the memory of the member.

**Read before upgrading**

- **One member after the other, from 0.75.0.** Storage schema stays **19**, cluster protocol stays **8**, and members of both releases replicate with each other. A member can go back to 0.75.0 in the same way.
- **From 0.74.x, stop every member**, copy each data directory aside and start all of them on 0.76.0, as for 0.75.0. An older store goes to 0.74.x first.
- **Look for `cannot replicate` in the logs of 0.75.0 before the upgrade.** It means that one member holds a write that is too large to be sent, and that nothing that it wrote after it reaches the others. **Which member it is:** in the line `sync round failed`, the one that `peer` names, and in the line `a member did not confirm a schema change`, the one whose log it is, where `peer` is a healthy one. 0.75.0 does not say which document it is. Once the member runs 0.76.0, it names the document at `ERROR`, and only the member that has the problem logs that. 0.76.0 takes no such write any more, but does not repair a member that already holds one. [Operations](docs/operations.md#an-oplog-entry-is-too-large-to-be-sent) has the steps.
- **Some requests are refused now that were answered before**, with `400`, `413` or `503`, and each message names its limit. They are listed under Changed and under Fixed.
- **Set `cluster.expected_members` before the upgrade** if a member may be away during it. The members drop the dead lives of documents that are made and deleted over and over once all of them run 0.76.0, and one that is down, that no seed names and that wrote nothing lately is not known to them. [Operations](docs/operations.md#documents-that-are-made-and-deleted-over-and-over) says when that begins.
- **Going back to 0.75.0 works, with three things to know.** 0.75.0 does not start with `aggregate.expression_memory_bytes` in its configuration, so remove it first if you set it. Each member can log up to three findings of the digest, which are repaired within seconds. And do not use `kimmyd restore --until` of 0.75.0 on a member that ran beside one that had dropped dead lives: it can remove a document that stood at that time.
- **A page of documents has a limit for its bytes now**: 168 MiB on a member with 1 GiB of memory, 552 MiB with 2 GiB and 1,200 MiB with 4 GiB. Over it the answer is `413`, where the page used to end a small member. The `find` tool of MCP takes pages of up to a quarter of that. A page that its client does not read for 30 s is ended when others need the memory.
- **An update or a delete of many large documents makes more commits than before**, so it is all or nothing for fewer documents. The answer says how many `commits` it took.
- **Several members on one machine need a memory limit each, or their caches set.** The page cache and the vector cache follow the memory now.
- **`docker-compose.yml` limits each node to 2 GiB**, and what one aggregation may hold follows that limit. `KIMMY_MEM_LIMIT` raises it.
- **Several hundred open watches with very large filters can still end a member with 1 GiB**, as in 0.75.0, and only from users who are logged in. So can 100 watches that all resume at once over documents of 1 MB; 50 do not, where one was enough before. Give such a member fewer watchers or more memory.

### Changed

- **A peer applies new documents about seven times as fast ([ADR-312](docs/decisions.md#adr-312--a-new-document-from-a-peer-is-applied-as-it-came)).** Under the default merge policy `field`, a member that took over another's inserts read, joined and rebuilt the merge state of every document, although a document it has never seen has nothing to be joined with. Now it is applied as it came. On a workstation, data in memory, that is 68,000 documents a second where it was 9,000. In a cluster of three members with 2 processors each, the peers held everything 7 s after a bulk load of 10 s, where it took 26 s. Updates, deletes and documents that are already there are applied as before. Nothing changes in the store or the protocol.
- **Replacing a document is up to 1.5 times as fast over HTTP, and a page of `find` up to 1.2 times ([the measurements](docs/benchmarks.md)).** Both with 32 clients and the data in memory. The merge state of a document is decoded once for a write, and each document of a page is written into the answer when it is read.
- **Reading one stored document takes 4 to 7 % less time inside the storage engine than with 0.75.0**, and a scan without a filter 6 % less. Values of the common types are read from a stored document directly. A scan with a filter is level. (This entry first said 4 to 5 % less for every read of whole documents.)
- **A start that reads the whole oplog takes a fraction of the time on a disk that seeks ([ADR-313](docs/decisions.md#adr-313--the-walk-of-a-first-start-reads-the-file-in-its-order)).** The first start after a schema step and the first after a restore check the version vector against the oplog, in the order of its keys, which is not the order of the file. The pages are now read ahead in the order of the file. With 2.19 million entries (2.3 GB) on one spinning disk and nothing cached, that is 103 s for one member, where it was 210 s, and 5 minutes for three that start at once, where it was up to 27. For all of that it needs some 400 to 600 MiB of file cache beside the 300 MiB of the member itself; with 200 MiB a start takes about as long as with 0.75.0. An upgrade from 0.75.0 has no such start.
- **A write is refused with `413 document_too_large` if the document takes more than 40 MiB with its merge state ([ADR-311](docs/decisions.md#adr-311--a-write-whose-merge-state-could-not-be-sent-is-refused)).** This holds in collections with the merge policy `field`, the default, at every insert, replace and update, also with `$merge` and `$out`. The state names each field by its whole path up to three times, so it is large where many fields lie under long names: 100,000 numbers in a map under a name of 200 characters, or a map of a million numbers. Documents of records are nowhere near it. Before, such a write was stored, and then nothing that the member wrote after it reached the others. Deletes always pass, and so do all writes to collections with the policy `document`. **A document that is stored already and is over the 40 MiB can be read and deleted, but an update or a replace of it is refused unless what it leaves is within them.** Smaller values bring it there. Removing fields does not, and neither does a replace by a small document, where the names are most of it, because the names of fields that were removed stay for as long as the document lives: delete it and insert it in another shape. An insert of a document of 20 fields takes 3 % longer inside the storage engine, one of 100 fields 6 %.
- **A member that holds an oplog entry too large to be sent names it.** An entry of that kind was written by an earlier release, and an upgrade does not remove it: nothing that the member wrote after it reaches the others. It now logs the collection and the `_id` at `ERROR` and counts in `kimmy_sync_unsendable_total`; alert on any rise. **Look for `cannot replicate` in the logs before you upgrade.** [Operations](docs/operations.md#an-oplog-entry-is-too-large-to-be-sent) has the two ways out: delete the document and let retention remove the entry, which loses nothing else, or restore that member.
- **An expression no longer copies the fields it only reads ([ADR-314](docs/decisions.md#adr-314--what-one-request-may-nest-name-and-repeat)).** A comparison, `$size`, `$in`, `$sum`, `$slice` and the like read a field or a variable where it is, and so do `$map`, `$filter`, `$reduce` and `$zip` with what they go over. The sums by group of an array of 60,000 rows, made with a `$filter` for each of 50 groups, take 0.7 s in place of 3.4 s, and a sum over the few items of a small document about a quarter less time than with 0.75.0.
- **An aggregation has no limit on the number of documents ([ADR-315](docs/decisions.md#adr-315--memory-bounds-an-aggregation-and-no-number-of-documents)).** A pipeline that held, made, attached or answered more than 100,000 documents was refused with `400`, on every machine and with no setting. Now only the memory it may use bounds it, `aggregate.memory_limit_bytes`, which follows the memory of the machine: past it the answer is the `413` there has been since 0.59.0. With a limit of 4 GB, a million small documents go through a `$match`, a `$group` that keeps every one and a `$sort` in 8 s on a busy machine; on a member of 2 GB, whose limit is 107 MB, a `$sort` still holds about 65,000 documents of four numbers, as before, while a pipeline that only passes documents on has no limit. To see that a document is small costs a pipeline over small documents 3 to 8 % more instructions; the 8 are for six `$addFields` in a row. What `$lookup`, `$graphLookup`, `$densify`, `$facet` and `$bucketAuto` keep beside the documents is counted as well now, and a `$densify` range or a `$lookup` that would make too much is refused before it makes it.
- **`find_and_modify` with a `sort` takes any number of matches.** More than 10,000 were refused with `400`, also without a `sort`. The best match so far is kept while the others are looked at, so it holds one document, however many match. On a busy machine it took 47 ms to choose among 10,000 small documents, where it took 169, half a second among 100,000 and 4 s among a million. Every other write on the member waits that long, so an index on the filter is still worth having, and the request timeout ends a longer one with nothing written. Without a `sort` the first match is taken and the scan stops there, where before it read every document the filter matches; a document after it that the filter cannot be evaluated for no longer fails the request.
- **`$unwind` of a long array takes time in proportion to it.** What was left of the array was counted again for every element handed out. An array of 60,000 numbers took 21.7 s on a member of 2 GB and takes 0.16 s.
- **`explain` of an aggregation no longer has `source.maxDocuments`**, since there is no such limit. `memory.limitBytes` is the limit a run is held to.
- **A write is refused with `413 document_too_large` if the merge state of its document would take more than a quarter of the memory that the store leaves ([ADR-318](docs/decisions.md#adr-318--the-merge-state-of-a-wide-document-does-not-end-a-member)).** This holds in collections with the merge policy `field`, the default, and concerns documents with very many fields on small members: about 46,000 short fields with 1 GB, and 150,000 with 2 GB. From about 7 GB up the 40 MiB of ADR-311 are met first. A write that adds no field and no element of an array may take twice as much, and a delete is never refused. The startup log says the figure (`merge state memory`), and there is no setting. Give the members of a cluster the same memory: what a member takes, the others have to hold ([Operations](docs/operations.md#memory-of-the-merge-state-of-a-wide-document)).
- **Writes of documents with very many fields take less than half of the time and memory.** A `$set` of one field in a document of 200,000 takes 3.5 s and 0.6 GB, where it took 15 s and 1.4 GB, and holds the writer for as long.
- **A document that is inserted and deleted over and over no longer grows with the square of the rounds ([ADR-321](docs/decisions.md#adr-321--a-document-that-is-made-and-deleted-over-and-over-keeps-its-deletes-and-not-its-dead-lives)).** In a collection with the merge policy `field`, the default, a lock or a session under one `_id` got a merge state that listed for each round the deletes of all rounds before it, for as long as the join retention, a day. After 600 rounds the state was 2 MB and is now 20 KB. A document that has grown shrinks at its next insert, or at any write while it stands. **In a cluster this begins once every member runs 0.76.0**, and a member that goes back to 0.75.0 ends it; the members then take the longer states over again. A rewind to a time before the first entry that a member holds of such a document is refused, where it is not known whether the document stood then. **When a member goes back to 0.75.0, up to three `WARN` `a confirmed digest divergence; a document repair is planned` on each member are expected**, for a collection in which documents are made again at that moment, and one is possible when the last member is upgraded; it is harmless if `a divergence repair ended` with `outcome` `applied` follows and it does not come back, and else it is a real one ([Operations](docs/operations.md#the-cut-digest)). **Do not run `kimmyd restore --until` of 0.75.0 once a member of 0.76.0 has logged that it drops the spent lives:** it can take away a document that stood at the target, without an error; use the `kimmyd` of 0.76.0. **Set `cluster.expected_members` before the upgrade**: the members then also wait for one that is down and that no seed names. For a lock that is taken many times a minute, updating a field of one document is still the better way: [Operations](docs/operations.md#documents-that-are-made-and-deleted-over-and-over).
- **The page cache and the cache of vector graphs follow the memory of the machine ([ADR-316](docs/decisions.md#adr-316--vector-builds-and-the-two-caches-follow-the-machine)).** `storage.cache_bytes` and `vector.index_cache.max_bytes` were 256 and 512 MiB on every machine. Where they are not set, each is now an eighth of the memory the process may use, and never less than before: a member of 16 GiB has 2 GiB for each. The memory is the tightest limit of the container or unit, else the RAM of the machine, as for aggregations. Up to 2 GiB of memory nothing changes. The caches fill with use; nothing more is taken at the start. The startup log and `kimmyd check-config` say both sizes and where they came from.
  - **On a machine shared with other programs or other members, give each member a memory limit, or set both values.** A member without a limit sees the RAM of the whole machine and may grow to about 40 % of it, and so may each other member there. See [The two caches](docs/operations.md#the-two-caches).
  - **`docker-compose.yml` gives each of its three nodes a limit of 2 GiB, and that lowers what an aggregation may hold.** The memory for aggregations is worked out from the same limit. On a host with 46 GiB one aggregation could hold 2,484 MB, and all of them together 4,969. Under the limit it is 107 and 215, so a pipeline that worked can be answered `413 answer_too_large` after the upgrade. `KIMMY_MEM_LIMIT` raises the limit, for example `KIMMY_MEM_LIMIT=12g`, and these sizes with it.
  - **`MemoryHigh=` of a unit counts as a memory limit now**, for the two caches and for aggregations. A unit that has it without a tighter `MemoryMax=` gets smaller limits for aggregations than before. Set `aggregate.memory_pool_bytes` to keep them.
  - **A member with less than 2 GiB of memory and vector collections should set both.** With both caches full and a heavy load beside, one of 1 GiB can run out of memory, as with earlier releases. The same section has values that hold.
  - **A configuration made from `kimmy.example.toml` sets the old values and keeps them.** Remove the two lines to let the caches follow the memory. A value that is set always wins, also one equal to the old default.
  - Two new gauges say how large the caches of a running member may grow: `kimmy_storage_cache_max_bytes` and `kimmy_vector_index_cache_max_bytes`.
- **Many searches at once no longer pass `vector.index_cache.max_bytes`.** A search of a collection without a graph, as every one with the metric `dot`, packs the vectors it scans for the next search. Each did that for itself, up to half of the bound, and it was not counted. With 75,000 vectors of 1,536 dimensions, 16 searches at once after a write took a member to 7 GiB with the old bound of 512 MiB. They take it to 0.8 GiB now, with a bound of 1 GiB. Now what is being packed counts from the start, and so does a graph that a search reads from its snapshot after a start. One search at a time packs a collection, and the others scan meanwhile. Where the packed vectors of all collections do not fit, those in use stay for eight times as long as it took to pack them before others take their place, and none makes way for a collection that was last written to while it was packed. A repeated search is answered from the packed vectors as before. `kimmy_vector_index_cache_bytes` has always counted the packed vectors that were kept, and counts these too.
- **Graphs of vector collections are built faster on machines with more than eight processors ([ADR-316](docs/decisions.md#adr-316--vector-builds-and-the-two-caches-follow-the-machine)).** A build took at most 4 threads on every machine. It now takes half of the processors where there are more than eight. On a workstation with 16, a graph of 10,000 vectors of 384 dimensions is built in a little more than half the time. What a search finds is as good as before, measured up to 256 threads. While a graph is built, it takes those processors; `vector.index_cache.build_concurrency` still says how many are built at once, and stays 1.
  - **Who raised `build_concurrency` should look at it again, because it multiplies.** 4 builds on 64 processors were 16 threads and would be 128.
  - **To give a member fewer processors, give it a CPU limit**: `docker run --cpus`, `CPUQuota=` in a systemd unit, `resources.limits.cpu` in Kubernetes. A weight or a Kubernetes request does not count, and a member then takes half of all the processors of the host.
  - Where the system refuses a thread, at the limit of a container or a unit, the build goes on with those it has. That could end the process before.

### Added

- **A setting for the memory of expressions, `aggregate.expression_memory_bytes`** (`KIMMY_AGGREGATE_EXPRESSION_MEMORY_BYTES`, `--aggregate-expression-memory-bytes`). It is what the values in hand of expressions, filters and sort keys may take on a member, of all requests together. Unset, it is a quarter of the memory of the container or the machine: 512 MiB for a member of 2 GiB. The startup log says what it is and why. See [Operations](docs/operations.md#memory-of-expressions).

### Fixed

One request could end a node, some of them from a user who may only read. These are the ways that are closed, and what is refused instead ([ADR-314](docs/decisions.md#adr-314--what-one-request-may-nest-name-and-repeat)).

- **By nesting a value.** A `$reduce` whose body puts its value inside a document or an array (`{"v": "$$value"}`) nests it a level deeper for each element, and so does each stage of a long pipeline that wraps what it is given. After some thousands of levels the node ended with a stack overflow, whether the value was part of the answer or not: with a request of under 200 bytes, in an aggregation, in the `$expr` of a `find` and in an update pipeline. A value a query builds is now at most **256 levels** deep, itself included, and a request that would build a deeper one is refused with `400` and a message that names the limit. That is twice what a stored document may have, and the limit on what is stored stays 128 levels. See [the HTTP reference](docs/http-api.md).
- **By a dotted path that is thousands of names long.** A projection, a computed field, `$unset`, the output of `$setWindowFields` and `$fill`, `includeArrayIndex`, an update's `$set` or `$rename`, and the filter of an upsert each made a level for every name of a path. A path in any of these places, or in a sort or an expression, now has at most 256 names; a longer one is refused with `400`.
- **By a path of digits over arrays in arrays.** In `a.0.0.0` each digit is a position in an array and a field of its members, and both are followed. Over arrays of `{"0": [...]}` in one another the work and the memory doubled with every name, so a filter of 50 names used up the memory of a node in seconds: in a `$match`, a `find`, an `$elemMatch`, the `localField` of a `$lookup`, an array filter or the filter of a watch. In the filter of an update it held up every write of the node as well. Each array is now read once for each part of the path that leads to it. The answers are the same. The text that is made for an embedding can differ: it lists a value once for every way to it, and past 65,536 elements that are read again it no longer does.
- **By one value written to every element of an array.** `{"$set": {"v.x": "$v"}}` over an array of 10,000 numbers, or an update's `{"$set": {"l.$[].x": <1 MB of text>}}` over 20,000 elements, wrote gigabytes before the document was measured. The value is now counted at each element before it is written, and the request is refused with a `413` where the document would be over 16 MiB. The same goes for the nulls that fill an array up to a position past its end, and for a long path that an update writes to, or takes from, every element.
- **By many values in hand at one time.** `{"$sum": ["$v", "$v", ...]}` copied the field for each operand before it added the first, so a request of 4 KB with 500 operands over a field of a few megabytes took all the memory of a node: in any operator that takes a list, in `$zip`, in the variables of a `$let` and of a `$lookup`, and in the values of a `$fill`. A few were enough where the values are small documents or numbers, which take up to eighty times their size as BSON in memory. It took an aggregation, the `$expr` of a `find`, an update pipeline, `arrayFilters` or the filter of a watch. What expressions have in hand is now counted as the memory it takes, for all requests of a member together, against the new setting. A request that needs more than that alone is refused with `413`; requests that need much of it have it one after the other, and one that has waited five seconds for its turn is answered with `503` and `retry: wait`. The large values that a document is sorted by are counted there as well.
- **By a sliding window.** A `$setWindowFields` over a range of documents keeps values of every row in it, and with large documents that was not counted. Nor were the columns and lists of the stage, and of a `$fill` with a method, which take some 130 bytes and more for each document and output, also where the output is a field that is missing. Both count to the memory of the aggregation now, as what a `$group` keeps does. The sort by `sortBy` ends when the time of the request does.
- **By the index entries of one request.** Every entry of a compound index over an array holds the other fields whole, so a bulk insert of 2 MB could write 5 GB into the indexes in one commit. The node could run out of memory, and no other write was made for minutes. One document may now have 64 MiB of keys in one index, and one commit 256 MiB of entries. An update or a delete of many documents, a `$merge` and a `$out` are not refused: they go on in a new commit after 64 MiB.
- **By the filter of a watch.** Its evaluation had no end, and went on after the client had left. Now each event has the time of a request (`server.request_timeout_secs`), and an evaluation ends when the client does. The filters of a webhook have two seconds. An event whose filter needs more time, or more memory than there is, **is sent without its document**, with `"fullDocumentOmitted": true` and `"omittedReason": "filterNotEvaluated"`, so that nothing is passed over in silence. See [Change streams](docs/change-streams.md#server-side-filtering-filter-and-operations).
- **By one slow evaluation.** A `find` that names an `_id` and asks for more in its filter, the stages of an aggregation after a `$group` or a `$sort`, and the filter of a webhook were worked out on a thread that serves the connections. While one of them went on, for up to `server.request_timeout_secs`, the node could answer nobody else, not even `/healthz`. They no longer hold such a thread.
- **By answers over MCP that nobody reads.** What the `aggregate` tool answered stopped counting against the memory of aggregations when it was ready, not when it was sent. About thirty clients that asked for a large answer and read it slowly used up the memory of a member of 2 GB, with 38 MB each. It now counts until it has been sent, as it does over REST, and what does not fit is refused with the usual `413` or `503`. A client that never reads its answer keeps that part of the memory for as long as it stays connected, over MCP as over REST.
- **By one wide document in an aggregation.** `{"$range": [0, 430000]}` in three fields makes a document of 200 MB out of nothing, and stages that pass documents on one at a time did not count it, nor the copy that each of them makes. Eight clients with twenty such stages each ended a member of 2 GB. A document of more than 64 KiB is counted now while the stages have it.
- **By large bodies of small values ([ADR-319](docs/decisions.md#adr-319--the-bodies-of-requests-do-not-end-a-member)).** JSON is far smaller than what is made of it. A body of 1.9 MB with 480,000 lists of one number took 660 MB as the filter of a `find`, so four of them at one time ended a member of 2 GB. What a body takes is now worked out before it is parsed, and all requests together may take a quarter of the memory that the store leaves. A request that finds too little there waits for its turn. None is refused for what is in its body, and small ones never wait. An HTTP/2 connection takes 512 requests at one time (200 before), of which 448 may wait, and a client may send 256 KiB of each body before it is read (1 MiB before). Two new metrics say what is held and how many were refused, and the startup log has the figure: [Memory of the bodies of requests](docs/operations.md#memory-of-the-bodies-of-requests).
- **By one part of a request times another ([ADR-320](docs/decisions.md#adr-320--one-request-does-not-hold-one-of-its-parts-times-another)).** A `$in` of 10,000 numbers behind an equality with a text of 100,000 characters, on an index over both, held the text 30,000 times, which is 5 GB. The same happened to an entry of `arrayFilters` that many paths of an update name, to a list inside many `$not`, `$elemMatch` or `$all`, also in `restrictSearchWithMatch`, and to the stages inside many `$lookup` or `$unionWith`. Requests of 0.2 to 2 MB ended members of 2 and 4 GB. Each part is held once now, and plans and answers are the same. Numbers of such a `$in` that are not stored are passed over and no longer looked up one by one, so 140,000 of them behind a text of 1 MB take 0.2 seconds.
- **By one update of many large documents ([ADR-086](docs/decisions.md#adr-086--a-multi-write-commits-in-bounded-chunks)).** An update or a delete with `multi: true` held up to 1,000 documents until they were committed, whatever their size, and so did a `$merge` those that it replaced or merged. One ordinary `$set` over 200 documents of 1 MB ended a member of 1 GB in seconds. A commit now ends when its documents take an eighth of the memory that the store leaves, 56 MiB with 1 GB and 184 MiB with 2 GB, and the request goes on in the next one. Nothing is refused. The same update takes 11 s there, in 67 commits, and the other writes of the member go on between them.
- **By a reader that is behind on large documents ([ADR-323](docs/decisions.md#adr-323--a-reader-of-the-log-that-is-behind-does-not-end-a-member)).** A watch, a peer, a webhook and the embedding worker read the log ahead by a number of entries, each with its document, and kept them for as long as their client, peer, receiver or provider took. One watch that resumed over 1,000 documents of 1 MB ended a member of 1 GB before its first event, and so did a peer that had been away while they were written, again after each restart. What is read ahead now also ends by its bytes: 4 MiB for a stream, 16 MiB for a peer. Events, their order and their tokens are the same, and members of 0.75.0 and this one take each other's windows.
- **By many stamps in the `covers` of a `find`.** There is an answer for each stamp and each document of the page, so 1.8 MB of stamps against a page of 10,000 documents took more than 3 GB. The answers count to `aggregate.memory_limit_bytes` now, before they are written.
- **By a page of large documents ([ADR-322](docs/decisions.md#adr-322--a-page-of-documents-costs-once-what-it-answers)).** A `find` held all documents of its page decoded until it wrote the answer. A list of order lines takes 15 times its text that way, so the default page of 100 documents of 1 MB took 1.3 GB, and one of 300 more than 4 GB. Each document is written when it is read now, and only the answer is held. That is counted from 1 MB on, until it has been sent. The pages of a member may take three eighths of the memory that the store leaves, and one page all of that: 168 MiB with 1 GB, 552 MiB with 2 GB, 1,200 MiB with 4 GB. The write of a very large document takes room from the same account, so that the two do not end the member together. A page that its client has not read for 30 s is ended when another request needs its room, with a line in the log. A page is never cut short: over the limit it is refused. The startup log has the figure (`page memory`): [Memory of pages](docs/operations.md#memory-of-pages-of-documents).
- **A validator or a partial index filter that is nested too deeply no longer makes a store unusable.** One of 125 levels and more was taken, and then the collection could be neither listed nor dropped, and the node did not start again. A definition is now refused with `400` where it could not be read back. That is above 124 levels for a validator and the output schema of a summary and above 123 for a partial filter if the deepest value is a number, one level more for a string, a boolean or a null, and one less for a date or binary data. **A store that holds such a definition opens again** with this release, and the definition can be listed, replaced and removed.

An answer over MCP that is nested deeper than 32 levels is printed on one line, and no longer indented.

**An update or a delete of many documents over a range of an index is no longer refused with `413 answer_too_large` or `503 timeout` because a thousand of them take more memory than it may have.** The commit ends there and the request goes on in the next one. It is still refused where the range alone, of millions of keys, takes that much, or a single document does.

**An update or a delete of many large documents makes more commits than before**, and `commits` in the answer says how many. A thousand documents of up to about 3 KB are still one on a member of 1 GB. With `storage.multi_chunk_docs = 10000` a request of up to 10,000 documents is all or nothing only where they fit in one commit. A request of several commits does not follow documents that are inserted after it began.

**What was answered before and is refused now:**

- A value that an expression or a chain of stages nests deeper than 256 levels, also where it is not part of the answer: `400`. That includes a stage that copies a nested field of a stored document that is deeper than that, such as `$project: {"v": "$v"}`, a `$group` that keeps it, or a `$lookup` that adds to the document. Releases before 0.75.0 could store such a document by updates in a collection with the merge policy `document`. `find` still returns it, and `$unset` or a delete removes it.
- A path of more than 256 names: `400`. In a projection, a computed field and any `"$a.b"` of an expression, the key of a `$group` included; in `$unset`, `$unwind`, `$densify`, `$fill`, `$setWindowFields` and the `let` of a `$lookup`; in a sort, also where an index on that path exists, and in the `$sort` of a `$push`; and in every operator of an update, also in `$unset`, `$pull`, `$pullAll`, `$pop` and `$setOnInsert`, which were a success without a change. The paths of a filter, of an index and of the `localField` and `foreignField` of a join are not limited, nor is `sortBy` of `$sortArray`.
- A stage or a pipeline update that writes a value through an array (`$addFields`, `$set` or `$project` with `l.x`) where the document would be over 16 MiB: `413`. The value was counted once, however many elements it was written to, so such a request was answered also where a later stage made the document small again.
- An expression, a filter or a sort whose values in hand take more memory than `aggregate.expression_memory_bytes`: `413`, and `503` while other requests have it.
- A request with a large body that has waited for nine tenths of its time while other such requests had the memory for bodies, or that finds a great many that wait already: `503 timeout` with `retry: wait`. Nothing was read or written.
- An aggregation over MCP whose answer is near the memory limit: `413`. The answer is written twice, as text for the model and as JSON, and both are counted now at the length they get, beside its values. On a member of 2 GB, 24 MB of texts of 4 KB fit where 46 MB did, and 38,000 documents of four numbers where 69,000 did. Characters that JSON has to escape are counted as what they become: 11 MB of nothing but quotes fit where 32 MB did, and 5 MB of control characters where 17 MB did. Over REST the same fit as before.
- An aggregation whose stages hold much beside its documents, near the memory limit: `413`. On a member of 2 GB, over documents of four numbers, a `$densify` with a partition for each document takes 41,000 where it took 71,000, a `$facet` with two branches that keep every document 22,000 where it took 33,000, and a `$graphLookup` may read 62,000 foreign documents where it read 71,000. They held that memory before as well, and nothing counted it.
- An aggregation in which one document takes more than half the memory limit while a stage makes another of it: `413`.
- A `$setWindowFields` whose windows keep more than `aggregate.memory_limit_bytes`, or a `$setWindowFields` or `$fill` that has more in its documents, columns and lists together: `413`.
- An update of a document in a collection with the merge policy `document`, if the document as it was and as the update leaves it take more than five eighths of the memory that the store leaves, or than half of it where the update adds a field or an element of an array: `413`. This concerns long arrays of small documents on small members, for example 340,000 of `{"x": 1}` with 2 GB and 100,000 with 1 GB. A replace and a delete are not refused.
- A client's write that would put more than 64 MiB of keys for one document into one index, or an index that would need them: `400`. A compound index over an array and a large text comes to that, because every key holds the text.
- A `$regexFind` or `$regexFindAll` with some thousands of groups, or some hundreds on a small member, where the memory to find them (it grows with the square of the groups) is more than `aggregate.expression_memory_bytes`: `413`. What a `$regexFind` answers counts there too: many groups can each match a long text.
- An insert, a bulk insert or an update of one document that would add more than 256 MiB of index entries: `413`. On a member with less than about 5 GiB of memory it is less: 92 MiB with 2 GiB, 28 MiB with 1 GiB.
- A validator, a partial index filter or the output schema of a summary that is nested deeper than can be read back: `400`.
- A `find` whose answers to `covers` take more than `aggregate.memory_limit_bytes`, about seven bytes for each stamp and document: `413`, and `503` while other requests have the memory. Up to 64 KiB they are not counted.
- A page of a `find` that takes more than three eighths of the memory that the store leaves: `413 answer_too_large`. Use a smaller `limit` and go on with `nextCursor`, or a `projection`. A sort that no index serves counts the documents that `skip` passes over as well. The `find` tool of MCP writes a page three times and all of that counts, so with 1 GB of memory it takes pages of up to 42 MB, where 80 MB were answered. While other pages, or the write of a very large document, have the memory it is `503 timeout`, with `retry: wait`.
- An update, or a replace, of a very large document while large pages that clients have not read to the end have the memory: `503 timeout`, with nothing written. With 1 GB of memory that is a list of 13,000 order lines or more, and in a collection with the merge policy `field` a document that is over what one write may take.

One small update could stop every write of a node for minutes, past its own time limit of 30 s. That is closed too ([ADR-317](docs/decisions.md#adr-317--the-work-of-one-small-update-is-not-the-product-of-its-parts-and-ends-at-the-deadline)).

- **`$rename` and `$unset` of many fields take as long as one pass over the document.** A `$rename` of 5,000 fields took two minutes and takes 0.4 seconds, an `$unset` of 40,000 fields 78 seconds and 1.4. The same goes for `$$REMOVE` in a stage and for a projection that leaves out many fields. The fields that stay keep their order, and what the update writes is the same.
- **`$in`, `$nin`, `$all` and `$pullAll` with a long list over a long array** no longer compare every value of the list with every element. A list of 1,000 values over an array of a million numbers took 36 seconds and more, and takes 0.6 seconds with `$in` and 1.6 with `$pullAll`. The answers are the same.
- **One field set in a document that is wide at a deep level** took 51 seconds with 20,000 fields 97 levels deep, a document of 311 KB. It takes 1.9. Updates of ordinary documents under the merge policy `field` use a little less time too.
- **An update of a wide document under the merge policy `field` takes half of the memory or less.** Every update of one field reads the merge state of the whole document. With 60,000 other fields 97 levels deep that took 1.5 GB and takes 0.6, with 400,000 short fields at the top 2.6 GB and 1.3.
- **The groups of a regular expression cost memory only where they are asked for.** A search with a pattern of 6 KB that has 3,000 groups took 0.6 GB: eight `find`s at one time took 6.3 GB, and a validator with such a pattern kept it. A filter, `$regexMatch`, `$jsonSchema` and a validator only ask whether a text matches, and take a few megabytes now.
- **A filter ends at the request's time limit** (`server.request_timeout_secs`), also in the middle of one document, and so do `$jsonSchema`, the validator an update is checked with and a regular expression over a long text. An update that ends there answers `503 timeout` and has written nothing, and the write that waited goes on. Before, a filter of a thousand conditions over an array of a million numbers, or a pattern such as `(a|b)*a(a|b){3000}[^ab]` over 16 MB of text, was let run to its end.
- **An insert of a document of 101 to 128 levels into a collection with the merge policy `field` is refused with `400`** and a message that names the limit of 100. It answered `500`, a storage failure, and logged a corrupt record that was not there.
- **The repair of a collection no longer stands still at two large entries in a row.** A member that repairs a collection from a peer's log asked for the same entry again and again where it and the next one did not fit into one frame of 64 MiB together, and as long as that went on, nothing that the peer wrote reached it. The repair goes on with the peer's snapshot of the collection now.
- **A member holds no more memory after an unclean stop than after a clean one ([ADR-288](docs/decisions.md#adr-288--kimmyd-disables-mimalloc-transparent-huge-pages-allow_thp-by-default)).** The start after a crash replays the commit log into the page cache, and that memory was not used again when other pages took its place: with a page cache of 256 MiB a member had 665 MB after such a start and two scans of a collection larger than the cache, and 343 after a clean start. It stayed so until the next clean start. It has 335 now.
- **Small updates of a document with very many fields could end a member.** Two updates of 150 bytes made a document of 400,000 fields, under every limit. After that each `$set` of one field took 2.8 GB and held the writer for 19 s, and a member of 2 GB was ended by it. What such a write takes is worked out first now.
- **An update of a long array of small documents could end a member of 2 GB**, also under the merge policy `document`, which has no merge state. The document was in memory up to four times, 16 MiB of `{"x": 1}` with 0.6 GB each time. `$push`, `$addToSet`, `$pull`, `$pullAll` and `$pop` change the array now without a copy of it, and `$rename` moves the value. A replacement and the answer of a `find_and_modify` make no copy either, and that answer is made before the next write has its turn: four at once that each returned a document of 8 MB ended a member of 1 GB. Two are left, the document as it was and as the update leaves it, and an update that would take too much of the member's memory for them is refused before the second is made ([ADR-318](docs/decisions.md#adr-318--the-merge-state-of-a-wide-document-does-not-end-a-member)).
- **A small request could make a member need any amount of memory.** The state of 130,000 fields under one name of 1 MB is 400 GB, from a request of 2 MB, and it was built before anything looked at its size. It is counted first now.

## 0.75.0 - 2026-12-27

Under the default merge policy `field`, bulk inserts from 8 clients or more run at about twice the rate of 0.74.0 and write about half as much to the disk for each document. The upgrade is in place, with every member stopped, and **there is no way back without the copy made before it**.

**Read before upgrading**

- **0.75.0 upgrades a 0.74.x store in place: stop every member, copy each data directory aside, start every member on 0.75.0. No wipe, no reseed.** The copy is of the whole directory, `kimmy.wal/` with it. Storage schema goes from **18 to 19**, in a step that changes no row; cluster protocol stays **8**, and the storage engine stays **redb 5.0.1**. See [Upgrades](docs/operations.md#upgrades).
- **A store or backup of 0.69.x to 0.73.x (schema 17) is not upgraded directly.** It is refused with nothing written. Start every member on 0.74.x first, until each logs `upgraded the store`, then on 0.75.0.
- **Do not upgrade one member after the other.** A member of 0.74.x and one of 0.75.0 refuse each other's connections, although the protocol number is the same, because their storage schemas differ. Until the last member is upgraded the two halves do not replicate with each other.
- **There is no downgrade.** 0.74.x refuses a store or a backup of 0.75.0 and writes nothing to it. To go back, stop every member, move the whole data directory aside, put back the whole copy made before the upgrade, and start 0.74.x. What was written after the upgrade is lost.
- **The first start reads the whole oplog once**, which on a slow disk can take minutes with a large one. `/healthz` answers meanwhile and `/readyz` says `503`.
- **If documents hold subdocuments that look like extended JSON, such as `{"$oid": "...", "x": 1}`, drop and create the indexes over those fields once** after the upgrade. The reason is under Fixed.

### Changed

- **The merge state of a document as it was inserted is not stored ([ADR-308](docs/decisions.md#adr-308--the-merge-state-of-a-document-as-it-was-inserted-is-not-stored)).** Under the default merge policy `field` every document was stored a second time, field by field, in its row and in the log. For a document that was only ever inserted this says nothing that the row does not say, so it is made again when it is needed. A bulk load writes less than half as much to the disk and is faster. A document's first update writes its full state, as before.
- **Embeddings and summaries cost next to nothing where no collection uses them ([ADR-309](docs/decisions.md#adr-309--a-worker-passes-over-what-is-not-its-own-without-reading-it)).** The two background workers read and decoded every entry of the oplog, their own or not. While no collection has a vector configuration, or summaries, its worker now moves its position to the end of the oplog without looking at the entries, at most ten times a second. Where some collections have one, the entries of all others are passed over by the first bytes of their rows. Turning a feature on works as before: what was written before the change is covered by the scan that the change starts. Under a steady stream of writes that scan can begin up to 0.1 s later. There is no setting, and nothing changes in the store or the protocol.
- **An index build over a small collection is one append to the commit log.** In 0.74.0 every index build was made durable in the database file, so many of them at once waited for one flush after the other. That is left to collections of more than 10,000 documents and to indexes with more than 16 MiB of entries.
- **A bulk insert holds the writer for less time ([ADR-310](docs/decisions.md#adr-310--what-a-bulk-wave-can-do-without-the-writer-it-does-before-it-takes-the-writer-or-after-it-hands-it-on)).** What needs no writer is done before or after it: ids are hashed and index keys made first, the rows go to the commit log in one piece, and memory is freed when the next write already runs. Together with the merge state that is not stored, bulk inserts of 100 documents a request run at 2.4 times the rate of 0.74.0 at 32 clients, 2.3 times at 8 and 1.3 times at one, on a workstation, by a node with 4 cores, documents of 357 bytes and the data in memory. With one secondary index it is 1.8 times at 32 clients. On the NVMe drive of that machine it was 2.3, 2.2 and 1.3 times at 32 clients in three runs of 5 seconds, and 2.3 and 2.6 times in two of three minutes at the limit of the drive. A drive that is slowed down by hours of writing can take nearly all of the gain. **In a cluster the peers fall further behind during such a load than before**, because they apply about 12,000 documents a second, only a little more than with 0.74.0. More in [Benchmarks](docs/benchmarks.md).

### Fixed

- **A subdocument that spells a value in extended JSON is read as what was stored.** `{"$oid": "...", "x": 1}` was stored as it was sent, and read as an object id without its `x`; `{"$code": "f()"}` was read as JavaScript code. **One document like `{"a": {"$code": "f()", "y": 1}}` made every `find` on its collection answer `500`**; such a collection can be read again. Documents that were only inserted hold what was sent, and are read as that now.
  - **What an earlier release stored wrongly does not come back.** In a collection with the merge policy `document`, any update of such a document stored the wrong reading in its place. Under the default policy `field` this happened only when the update rewrote that value or the array that holds it, for example with `$push` or `$rename`, or when `$merge` wrote into the existing document.
  - **Drop and create once every index over a field that holds such subdocuments.** It can have entries made from the wrong reading, on any member, and this release does not find them again to remove them. Until then a unique index can refuse a value that no document holds, with `409 unique_violation`, also after the document is deleted and also for an update of another field; `count` can count a document that is not there; and a `find` through the index can miss the document.
- **A document that is nested so deep that every read of it ends the process is no longer stored.** In a collection with the merge policy `document`, each update could nest a document deeper, and after some ten of them every `find` that met it overflowed the stack, again after each start. A write that would store a document deeper than 128 levels is refused with `400` now. The policy `field` had its own limit of 100 levels. A document that an earlier release stored so deep is still there: if one ends the process, drop its collection, because deleting or replacing it reads it too.
- **A webhook no longer stands still at a document that is too deep for its dead-letter collection.** A dead letter holds the document one level deeper than it was. Under the merge policy `field`, one of a document of 100 levels was refused each time, and nothing after it was delivered. The document is now left out, with `omittedReason: "documentTooDeep"`.
- **An index drop, or a write of more than 16 MiB, no longer takes the place of a commit that failed.** Between a commit whose outcome is unknown to its client, because the storage failed, and the end of the process, one could still reach the database file under that commit's number, and the next start left the earlier commit out. Both had been answered with an error, so nothing that was acknowledged was lost.
- **A webhook with a dead-letter collection reads a large nested document with as much memory as it is long.** It took a copy for each level: over 1 GB for a document of 12 MB that was 90 levels deep.

## 0.74.0 - 2026-12-26

Writes are made durable in a commit log and no longer in the database file itself, with the same guarantee. On one NVMe workstation small writes over HTTP are 1.2 to 3.4 times as fast. A bulk load that keeps a drive at its limit can be slower. The upgrade is in place, with every member stopped, and **there is no way back without the copy made before it**.

**Read before upgrading**

- **0.74.0 upgrades a 0.73.x, 0.72.x, 0.71.x, 0.70.x, or 0.69.x store in place: stop every member, copy each data directory aside, start every member on 0.74.0. No wipe, no reseed.** Storage schema goes from **17 to 18**, in a step that changes no row; cluster protocol stays **8**, the storage engine stays **redb 5.0.1**, and `I_EPOCH` stays **1**. See [Upgrades](docs/operations.md#upgrades).
- **Do not upgrade one member after the other.** Members of 0.73.x and 0.74.0 refuse each other's connections, although the protocol number is the same, because their storage schemas differ. In a rolling restart the two halves neither replicate nor confirm schema changes with each other until the last member is upgraded.
- **A store or backup of 0.68.x or 0.67.x (schema 16) is no longer upgraded directly.** It is refused with nothing written. Start every member on 0.73.x first, until each logs `upgraded the store`, then on 0.74.0.
- **There is no downgrade.** 0.73.x refuses a store or a backup of 0.74.0 and writes nothing to it. To go back, stop every member, **move the whole 0.74.0 data directory aside**, put back the whole directory copied before the upgrade, and start 0.73.x. Do not put back single files: a `kimmy.wal/` or an `hnsw/` that stays belongs to the newer store, and with the wrong `hnsw/` vector searches can be wrong without an error. What was written after the upgrade is lost.
- **A data directory is now `kimmy.redb` and `kimmy.wal/`, and whatever copies, moves, restores or wipes one has to take both.** The database file alone can lack acknowledged writes. A store that was not stopped cleanly is refused without its log, and so is a store beside a log with commits that are not its own. Look for scripts and jobs that name `kimmy.redb`. `GET /v1/admin/backup` and `kimmyd restore` are used as before; a restore makes a new `kimmy.wal/` itself, and refuses a directory that still has an old one. See [Copying, moving or wiping a data directory](docs/operations.md#copying-moving-or-wiping-a-data-directory).
- **Every member needs more disk and more memory.** The log takes 256 MiB in every data directory, also in a small one, and **the first start writes all of it before the member is ready**: on a slow disk that can take half a minute or more, in which `/healthz` answers and `/readyz` says `503`. The database file now takes the disk space of its whole length as soon as it grows, and an older store does so at its first start; where the disk has no room for that, the node warns and commits are as slow as without the log. Up to 256 MiB of memory can be held for the database file beside `storage.cache_bytes`. Check the free space, with room for the copy of the data directory, and the memory limit before the upgrade.
- **There are new reasons for a start to be refused, and no way to force one.** A damaged, missing or foreign log means that acknowledged writes may be lost, so the node says which it is and stops. Where the log is not the one that the database file was used with, for example because an older copy of the file was put back, move the log aside and keep it, with the `hnsw/` that belongs to it. Otherwise put the right log back; or, for a member of a cluster, wipe the data directory and let it join again; or, for a single node, restore a backup. Each refusal is listed with what to do in [When a start refuses the commit log](docs/operations.md#when-a-start-refuses-the-commit-log).
- **Some existing metrics count something else now.** `kimmy_fsyncs` counts one durable write for each commit and one for each checkpoint, so it no longer equals `kimmy_commits` under `durable`. The write lock's `sync` figures are no longer what a client's commit waits for: that is `kimmy_commit_log_append_seconds`. `kimmy_store_repairs_total{rolled_back="true"}` now means that the newest commit in the log was not whole and was left out; a checkpoint that was rolled back and is still in the log counts as `rolled_back="false"`, because nothing is gone. `kimmy_write_lock_wait_seconds` includes the time a write waits for a disk that is behind, before it asks for the writer, and `kimmy_write_lock_wait_timeouts_total` counts the writes that gave up in that wait. No metric was removed or renamed. Check alerts that rest on them.

### Added

- **What the commit log does is on `/metrics` and the OTLP bridge.** How much of the log no checkpoint covers yet and how large the ring is, the time of appends and of checkpoints, checkpoints that failed, how long writers waited and for what, the commits a start applied, whether appends are direct writes, the memory held for the database file, and whether that file lacks disk blocks. The [metrics reference](docs/operations.md#metrics) says for each what to do about it. Of the two histograms the bridge has the counts and the sums, and not the buckets.
- **`kimmyd check-store` counts the commits that only the log has**, as `log_only_commits` in its JSON line, without applying them and without writing anything. It is `null` for a store that needs no log: one that was closed cleanly, or that no release with a log has opened. A log that a start would refuse is reported with that refusal.

### Changed

- **A commit is durable in a log before it is in the database file ([ADR-305](docs/decisions.md#adr-305--a-commit-is-durable-in-a-preallocated-log-before-it-is-in-the-database-file), [ADR-306](docs/decisions.md#adr-306--a-checkpoints-sync-does-not-hold-the-writer-and-the-files-blocks-are-there-before-they-are-needed)).** A write used to wait until every page it changed was written and flushed. It now waits for one append to a file that is already there, and the pages are written in the background, once for many commits. Small writes gain the most. On one NVMe workstation, measured at the storage engine without HTTP, one writer of single documents went from 239 to 776 docs/s against 0.73.1, and 32 writers from 2,988 to 7,601 docs/s ([the measurements](docs/benchmarks.md)). The guarantee is the same: a write is on the disk before it is answered, and a start after a crash applies what the database file lacks.
- **The usual small write is faster, and the slowest ones are not.** On one NVMe workstation, at the storage engine, the p50 of single documents fell from 4.0 to 1.0 ms with one writer and from 8.4 to 2.9 ms with 32. The p99 went from 8.1 to 5.6 ms and from 25 to 30 ms, and the longest write from 21 to 61 ms and from 67 to 102 ms, because of the work of a checkpoint and of pauses of the drive. On a spinning disk shared by three nodes the longest time that one transaction held the writer was 6 s, against 8 s.
- **A bulk load without pause can be slower on a drive that is at its limit ([the measurements](docs/benchmarks.md)).** 32 clients that insert 100 documents a request were 1.25 times as fast on a rested NVMe drive. Minutes later in the same runs, when the drive could no longer keep up, 0.74.0 fell to about half the rate of 0.73.1 in two of three runs. It writes about 3.6 KB to the disk for each such document, where 0.73.1 wrote 2.3 KB. Loading 100,000 documents of 4 KiB took 85 s instead of 74 s, in one run.
- **Where the disk is slower than the writers, they wait for it before they take the writer.** Clients, peers' entries, purges, retention and index builds wait in the same way, and only once three eighths of the log (96 MiB), or half of the memory that may be held for the database file, is in use: at most 5 s, and as long as the request may wait for the writer if there is no room at all. A request that finds none by then is refused with `503 timeout` and nothing is written, as when the writer is busy; the log line for it says `room=false`. See [How writes wait for checkpoints](docs/operations.md#how-writes-wait-for-checkpoints).
- **A large dropped collection is removed in the order of the file, and each of its pages is read about once ([ADR-307](docs/decisions.md#adr-307--the-purge-of-a-large-collection-goes-in-the-order-of-the-file)).** The background removal went in the order of the keys, which crosses the file again for every value of an index. Where a node's file cache was smaller than the collection, most pages were read several times. In a lab of three members on one spinning disk that dropped 400,000 documents with three indexes and had nothing of them in the file cache, in one run of each version, the two members that applied the drop took 610 and 581 s instead of 1,080 and 1,087 s, they read 1.5 and 1.6 GB instead of 3.7 and 3.6 GB for the load and the removal together, and the p99 of client writes meanwhile was 486 ms instead of 948 ms. Part of that is the commit log's. With the pages in the file cache a removal is short either way. The reading of a megabyte around a slow page, new in 0.73.1, is gone. There is no setting, and nothing changes in the store or the protocol.
- **Nothing is shown before it is durable, on any member.** Since 0.73.0 a read on a peer could go backwards after that peer crashed, because a replicated document could be read just before it was flushed. A member now has it on its disk first. With three members on one NVMe workstation a write became readable on the peers about 1 ms later after its answer (p50 2.7 to 3.8 ms), and sooner after its request (7.6 to 5.9 ms).
- **`storage.durability` decides only which writes share a commit.** Under both `coalesced` and `durable` a commit is one durable write to the log. There is no new setting, and none to run without the log.
- **`last_database_write_secs_ago`, logged at a start after an unclean stop, counts the log as well.** Without that it would name the last checkpoint and not the last write.

### Fixed

- **`docker build` of this repository works again.** The build stage lacked `vendor/`, so in 0.73.1 it stopped before it compiled anything. The published images were not affected.

## 0.73.1 - 2026-12-25

A no-wipe patch: the storage schema stays **17**, the cluster protocol stays **8**, the storage engine stays **redb 5.0.1**, and `I_EPOCH` stays **1**. Upgrades in place from 0.73.0, 0.72.x, 0.71.x, 0.70.x, 0.69.x, or 0.68.x (0.68.x performs the schema 16 -> 17 upgrade on startup). Stop every member and start them all on the new build; a cluster still runs one release. See [Upgrades](docs/operations.md#upgrades).

### Fixed

- **A dropped collection's rows are removed sooner on a spinning disk ([ADR-304](docs/decisions.md#adr-304--the-drop-purger-reads-the-megabyte-around-a-page-that-took-a-seek)).** Where a node's file cache was too small for its store, the background removal read the rows one page at a time, each a seek, and a collection created again under the name could not appear on that node until it had ended. When a page takes 4 ms or longer to read, the removal now reads the megabyte of the file around it too. In a three-member lab on one spinning disk, a member's purge of 1.56 million rows took about 750 s instead of 1,300 to 1,400 s. The purge reads more bytes in all and competes more with client writes for the disk: in the one run made with the change the slowest writes during it (p99) took 758 ms, 562 and 643 ms in two runs before it, and the member that made the drop could create the name again after 443 s, 382 and 408 s before. Where the file cache holds only a few percent of the collection's pages, a purge can take longer than it did. An SSD rarely takes that long, so little changes there. There is no setting, and nothing changes in the store, the protocol or the configuration.

## 0.73.0 - 2026-12-25

**Read before upgrading**

- **0.73.0 upgrades a 0.72.x, 0.71.x, 0.70.x, 0.69.x, or 0.68.x store in place: stop every member, copy each data directory aside, start every member on 0.73.0. No wipe, no reseed.** Storage schema stays **17**, cluster protocol stays **8**, the storage engine stays **redb 5.0.1**, and `I_EPOCH` stays **1** (0.68.x performs the schema 16 -> 17 upgrade on startup). Default `storage.durability` remains `"coalesced"`, HNSW `SNAPSHOT_FORMAT` remains **3**, and no configuration keys, error codes, or Prometheus metric names changed. Stop every member before starting them on 0.73.0; a cluster still runs one release. See [Upgrades](docs/operations.md#upgrades).
- **A read on a peer can go backwards after that peer crashes.** Under the default `coalesced` durability a member now shows a small window of another member's writes just before it has flushed them. If it crashes in that moment, it comes back without them and is sent them again. No acknowledged write is lost, because the member that took it had it on disk before it answered, and change streams, webhooks and durable cursors deliver only what is flushed. This could already happen while another writer was active. `storage.durability = "durable"` rules it out, but every commit then flushes on its own, and concurrent writes are much slower.
- **Inserts can be somewhat slower on a machine whose CPU goes to sleep between writes.** On the test machine, a laptop processor under the `schedutil` governor, bulk inserts from 32 clients are about 10% slower than on 0.72.0 (18% in one set of runs), and so, by about 10%, are single inserts on a node with 200 collections. The likely reason is that the node now keeps 1.3 to 2.2 cores busy under these loads and not 3.1 to 3.6, so the CPU sleeps deeper and clocks lower: with the CPU kept busy 0.73.0 is level with 0.72.0 or ahead of it. See [the measurements](docs/benchmarks.md#bulk-inserts-and-a-cpu-that-is-kept-awake).

### Changed

- **Background workers no longer read the whole collection catalogue for every write ([ADR-300](docs/decisions.md#adr-300--a-collection-is-found-by-its-id-from-memory-and-background-workers-are-told-which-collections-concern-them)).** The embedding and summary workers look up the collection of every write, and each lookup walked and parsed the definitions of all collections, even on a node that uses neither feature. A collection is now found by its id with one checked read, and the workers pass over writes to collections that use neither feature without reading anything. With 200 collections and neither feature configured, a bulk load of 100,000 documents used about 270 µs of CPU per document and left the node busy for 8 to 10 s afterwards; it now uses about 55 µs and leaves no backlog, whatever the number of collections. Change streams and webhooks used the same lookup and gain the same way. Turning on embedding or summaries still covers the documents already in the collection.
- **Concurrent replaces, deletes and one-document updates share a commit ([ADR-301](docs/decisions.md#adr-301--replaces-deletes-and-one-document-updates-share-a-transaction-with-the-writes-waiting-beside-them)).** Under the default `coalesced` durability, `PUT` and `DELETE` of a document, and `update`, `delete` and `find_and_modify` of one document found by `_id` or by complete index keys, now join the group commit that inserts already had. Answers are the same as before: each request still sees every write ahead of it, and a refused request affects no other. An update no longer rewrites index entries that did not change.
- **A member applies a peer's writes over tables it keeps open for the whole run ([ADR-302](docs/decisions.md#adr-302--a-replicated-run-keeps-its-tables-open-from-one-entry-to-the-next)).** Every replicated entry used to open and close about ten tables inside a transaction that was already shared. A run of entries now opens each once, and writes the version vectors, the mark of the live counts and the multikey flags once at its end, in the same transaction. Without the disk's part, a batch of 1,024 new documents is applied `2.6×` faster (`37,551` to `97,799` entries/s), one of replacements `2.5×`, one of new documents under two indexes `2.2×`, one of a `field` collection `1.3×`; a single entry costs what it did. The flush of a commit is unchanged, so a member whose disk flushes slowly gains less. Merge results, unique violations, arrival order, events and counts are the same entry for entry, and nothing changes in the store, the protocol or the configuration.
- **A change stream reads the log once for the writes it has caught up with, not once for each.** Every write wakes every stream, and a stream that had read a batch of writes read the log again, and found nothing, for the wake-up of each. The background workers follow the log the same way, so this was a cost of every write on every node. The embedding worker also looks for due cleanups once for each commit and not once for each document in it. In a different measurement from the one above, loading 178-byte documents in batches of 100 with one collection on tmpfs with neither vectors nor summaries in use, a node now spends about 56 microseconds of CPU per document instead of 74 to 85.
- **A replicated document can be read on a peer sooner ([ADR-303](docs/decisions.md#adr-303--a-peer-shows-a-replicated-document-before-it-flushes-it-and-no-stream-webhook-or-cursor-sees-it-until-then)).** A small window of documents from another member is visible to reads before this node has flushed it, and a pull woken by a push starts without waiting for a timer. A node that crashes in between comes back without those documents and is sent them again. Change streams, webhooks and durable cursors, and the positions a node reports to its peers, now follow only what is flushed, so an event that was delivered is never lost by a crash. Writes made by clients are answered after their flush, as before, and `storage.durability = "durable"` is unchanged. A `PUT` of a durable cursor can answer `503 timeout` when the collection it follows keeps being changed for two seconds; nothing was written then, and the request can be sent again.

### Fixed

- **A node could stop taking writes for good while it cleaned up after a dropped collection.** Under the default `coalesced` durability, the background removal of documents that a drop had overtaken held a lock while it waited for its commit to reach the disk. Another write that needed the same lock could hold the writer at that moment, and each then waited for the other until the node was restarted. The lock is now let go as soon as the commit is made. The same removal could also wait for a lock it held itself, where it ended one of two concurrent inserts of a document and the vectors of the other took the place of its own; it now makes that change under the lock it holds.
- **A member started from an older copy could miss one of its own lost writes for good.** Such a member asks its peers for the writes it made and no longer holds, a page at a time. Where a page was filled by another member's new writes, and its last one had the same timestamp as a lost write, the member went on past the lost write and took the peer's answer as complete. It now goes on from the exact row where the page ended.

## 0.72.0 - 2026-12-23

**Read before upgrading**

- **0.72.0 upgrades a 0.71.x, 0.70.x, 0.69.x, or 0.68.x store in place: stop every member, copy each data directory aside, start every member on 0.72.0. No wipe, no reseed.** Storage schema stays **17**, cluster protocol stays **8**, the storage engine stays **redb 5.0.1**, and `I_EPOCH` stays **1** (0.68.x performs the schema 16 -> 17 upgrade on startup). Default `storage.durability` remains `"coalesced"`, HNSW `SNAPSHOT_FORMAT` remains **3**, and no configuration keys, error codes, or Prometheus metric names changed. Stop every member before starting them on 0.72.0; a cluster still runs one release. See [Upgrades](docs/operations.md#upgrades).

### Changed

- **Verified JWT token TTL cache and single-snapshot raw-BSON point-read fast path ([ADR-296](docs/decisions.md#adr-296--verified-jwt-token-ttl-cache-and-single-snapshot-raw-bson-point-read-fast-path)).** Added a bounded (`2,048`-entry, 16-shard, `30 s` TTL) read-mostly `VerifiedTokenCache` keyed by `(SHA-256(token), federation_gen)` in `kimmy-api` so warm local and federated bearer tokens skip repeated cryptographic verification while still enforcing `exp`/`nbf`, immediate JWKS key-rotation invalidation, per-request `Sessions::check` revocation, federated stored-role resolution, and per-principal rate limiting. Complemented the point-read hot path with a single-snapshot zero-copy raw-BSON `GET .../docs/{id}` fast path (`Engine::read_versioned_covering_raw` + `RawDocJson`, avoiding full `MergeState` decode when `?covers=` is omitted), empty-body `drain_refused_body` bypass, and allocation-free `request_span` fast paths. HTTP `point read` rises `1.59×–1.67×` at 8–32 clients (up to `70,150 req/s` plaintext and `62,167 req/s` TLS, TLS 1c `1.46×` to `9,555 req/s`).
- **Persistent pooled peer streams for replication (`push_notify` and `sync_pull`) ([ADR-297](docs/decisions.md#adr-297--persistent-pooled-peer-streams-for-replication-push_notify-and-sync_pull)).** Added a bounded per-subsystem `PeerStreamPool` (`MAX_POOLED_PEERS = 64`, `POOL_IDLE_TTL = 120 s < STREAM_REUSE_WITHIN = 270 s < SERVE_IDLE_TIMEOUT = 300 s`, concurrent `500 ms`-bounded batch close, zero background tasks) with separate pools for outbound `push_notify` and `peers::replicate` sync pulls so steady-state writes and multi-batch catch-up drains reuse authenticated TLS 1.3 + HMAC sessions without per-hop handshakes. Enforces ADR-274 D13 epoch containment on both outbound reuse (`peer_epoch_current`) and inbound per-frame serving (`accept_handshake_claimed`), transparently redials once only on idle pre-reply `Closed | Io` failures (`!meta.heard_any`), tracks inbound `serve_with_wake` connections in a `JoinSet<()>` for immediate teardown on stop, and preserves `wait_for_pull_wake` drop-purge pausing and `BurstDebouncer`. Release-build 3-node spaced write convergence drops to `4.11 ms` total p50 (`3.57 ms` post-commit p50, `4.51 ms` p95) with zero extra handshakes.
- **Calibrated dimension-aware exact-vs-HNSW crossover, snapshot-compatible SIMD HNSW distances, and search-path cleanups ([ADR-298](docs/decisions.md#adr-298--calibrated-exact-vs-hnsw-crossover-min_vectors_for-snapshot-compatible-simd-hnsw-distances-and-search-path-tuning), [Vectors](docs/vectors.md#when-each-is-used)).** Replaced the fixed `500`-vector HNSW build threshold (which predated ADR-294's warm `PackedVectors` cache) with a dimension-aware `min_vectors_for(dim)` crossover (`10,000` at 384D, `8,000` at 768D, `6,000` at 1024D, `4,000` at 1536D, `2,000` at 3072D) so smaller corpora stay on warm packed exact search (`100%` recall, zero build cost, `2×–4×` lower RAM, `0.437 ms` at 4,000 × 384D). Added zero-`vendor/hnsw_rs`-edit 8-lane SIMD `DistCosine` and `DistL2` kernels with full bidirectional `SNAPSHOT_FORMAT = 3` compatibility (`1.52×–2.40×` faster HNSW builds, `1.87 s -> 1.11 s` at 4,000), seeded parallel builds with a 64-point sequential warm-up (`PARALLEL_BUILD_WARMUP = 64`), and raised the HNSW search beam floor to `ef >= 200` (lifting 10k isotropic 384D Recall@10 from `0.760` to `0.918` and latent-24D Recall@10 to `0.999` while staying `1.28×–1.59×` faster at 250–1,000 vectors). Added single-chunk `UniqueTopK`, flat pre-encoded HNSW hydration keys, single-lock `IndexCache` lookup with passed-through `vector_generation`, folded `only_live` hydration (`hydrate_vector_hits_by_keys_with_live`), and combined `vector_shadow_and_live_count` lookup.
- **Single-node bulk write optimization: sorted `CursorMut` bulk-splicing, off-lock `Field` compact templates, async combiner follower wait, EWMA hold-budgeted wave cap, and `vectors/bulk` fast path ([ADR-299](docs/decisions.md#adr-299--single-node-bulk-write-optimization-wave-wide-sorted-cursormut-bulk-splicing-off-lock-field-compact-templates-async-combiner-follower-wait-ewma-hold-budgeted-wave-cap-and-vectorsbulk-fast-path)).** Upgraded `WriteCombiner` to a wave-wide Phase 1 -> Phase 2 split that sorts and bulk-splices `INDEX_ENTRIES`, `DOCS`, and `OPLOG*` via `redb 5.0.1` `CursorMut::insert_before`, uses zero-clone document/oplog codecs and single-lock batched `LIVE_COUNTS`/`LIVE_DIGESTS` accounting, pre-serializes patchable `MergePolicy::Field` compact templates off-lock (`PreparedFreshTemplate`), awaits follower completion asynchronously via `tokio::sync::Notify` on HTTP `POST /docs` and `POST /bulk` (eliminating `block_in_place` OS-thread handoffs for followers), smooths the adaptive micro-linger target while keeping solo writes at `0 µs`, and adds an EWMA hold-budgeted adaptive wave cap (scaling pure-bulk waves up to `3,200` docs / `4 MiB` when wave lock-hold EWMA `< 20 ms`, clamping strictly to `1,000` docs on slow disks or when single inserts ride in the wave). Sped up `POST /vectors/bulk` with direct raw-BSON `VectorRecord::encode_bson_with_id_first`, header-only `Engine::read_sources_meta` for `byo` collections, hoisted metadata/bounds/indexes on a single `BulkWriteTables`, and sorted `CursorMut` splicing in `Engine::put_vectors_of_a_client_many`. Plaintext `bulk insert 100` rises `1.11×–1.38×` across 1–32 clients (up to `70,700 docs/s` at 32 clients with p99 `−34.7%`).
- **Refreshed `0.72.0` benchmarks and Criterion baseline ([Benchmarks](docs/benchmarks.md)).** Recorded `0.71.0 -> 0.72.0` measurements across HTTP reads/writes, `kimmy-storage`, `kimmy-vector` (including the 5 new `exact_packed` cells), and 3-node replication convergence in `docs/benchmarks.md` and refreshed `scripts/bench-baseline.json` across all 107 Criterion benchmarks.

## 0.71.0 - 2026-12-22

**Read before upgrading**

- **0.71.0 upgrades a 0.70.x, 0.69.x, or 0.68.x store in place: stop every member, copy each data directory aside, start every member on 0.71.0. No wipe, no reseed.** Storage schema stays **17**, cluster protocol stays **8**, the storage engine stays **redb 5.0.1**, and `I_EPOCH` stays **1** (0.68.x performs the schema 16 -> 17 upgrade on startup). No configuration keys or Prometheus metric names changed. Stop every member before starting them on 0.71.0; a cluster still runs one release. See [Upgrades](docs/operations.md#upgrades).

### Added

- **Bulk BYO vector ingest endpoint (`POST /v1/db/{db}/coll/{coll}/vectors/bulk`) ([ADR-294](docs/decisions.md#adr-294--vector-fast-path-generation-pinned-packed-f32-cache-zero-copy-in-ram-hnsw-re-scoring-bounded-parallel-build-and-bulk-byo-vector-ingest), [HTTP API](docs/http-api.md)).** Atomically stores client-supplied vectors for up to 1,000 documents in a single write transaction (`Engine::put_vectors_of_a_client_many`), validating all items and duplicate `_id`s up front and pre-encoding `VectorWrite` payloads outside the write lock (`{"documents": N, "stored": M}`).

### Changed

- **Leading-edge `push_notify` wakeup with trailing-edge burst coalescing ([ADR-292](docs/decisions.md#adr-292--leading-edge-push_notify-wakeup-with-trailing-edge-burst-coalescing)).** Replaced unconditional pre-send debounce sleeping in the outbound push-notify driver with a `BurstDebouncer` state machine that drains ready local commits and dispatches immediately on the leading edge when idle (removing the idle `25 ms` floor on interactive writes and cross-member watch/messaging deliveries) while coalescing follow-up bursts onto a fixed trailing edge at `last_dispatched_at + cluster.push_notify_debounce_ms`.
- **Bounded inline covered exact-key `find`, zero-copy raw-BSON JSON streaming, and bounded `walk_permits` ([ADR-293](docs/decisions.md#adr-293--bounded-inline-covered-exact-key-find-fast-path-zero-copy-raw-bson-json-streaming-and-bounded-walk_permits-for-general-scans)).** Added a single-snapshot inline fast path (`Engine::read_covered_exact_page`) for bounded (`skip + limit <= 256`) non-multikey exact-key indexed queries in `_id` order, streaming raw BSON slices directly into Extended JSON v2 bytes via `RawDocJson` (and `DocJson` on general HTTP `find` responses) without intermediate `serde_json::Value` DOM allocation. Added a lock-free `Engine::halted()` fast path and bounded `AppState::walk_permits` semaphore for general blocking scans (bypassed for point reads, inline covered `find`, and O(1) `live_count`). HTTP `find` (page of 100) improves `1.31×–1.50×` across 1–32 clients (up to `10,416 req/s` plaintext and `9,831 req/s` TLS).
- **Vector fast path: generation-pinned packed `f32` cache, zero-copy in-RAM HNSW re-scoring, and bounded parallel HNSW build ([ADR-294](docs/decisions.md#adr-294--vector-fast-path-generation-pinned-packed-f32-cache-zero-copy-in-ram-hnsw-re-scoring-bounded-parallel-build-and-bulk-byo-vector-ingest)).** Widened `similarity()` reductions to 8-lane SIMD-friendly chunks, added lightweight raw-BSON `HydratedVectorHit` parsing and single-transaction batched liveness checks (`Engine::are_documents_live`), added a generation-pinned `PackedVectors` cache under `vector.index_cache.max_bytes` for warm unfiltered exact scans (evicted LRU ahead of HNSW graphs), enabled zero-copy in-RAM HNSW candidate re-scoring with right-sized `ef` on fresh graphs, and parallelized HNSW graph builds (`>= 500` vectors, up to 4 scoped worker threads with cooperative stop checks). HNSW approximate search improves `2.22×–5.08×` (`0.161–1.153 ms` across 250–4,000 384-d vectors) and HNSW build improves `1.58×–3.39×` from 500 to 4,000 vectors (`6.33 s → 1.87 s` at 4,000).
- **Local insert fast path (`BulkWriteTables` / fresh `Field` compact encoder) and multi-writer single-transaction `WriteCombiner` ([ADR-295](docs/decisions.md#adr-295--local-insert-fast-path-bulkwritetables--fresh-field-compact-encoder-and-multi-writer-single-transaction-group-commit-writecombiner)).** Added single-pass fresh `MergePolicy::Field` compact encoding (`MergeState::encode_fresh_insert_compact`), single-open `BulkWriteTables<'txn>` table reuse across bulk inserts, zero-clone JSON-to-BSON body conversion on HTTP `POST /docs` and `POST /bulk`, and `WriteCombiner` to combine concurrent local inserts and bulk inserts under adaptive `coalesced` durability into one redb `Durability::Immediate` transaction with off-lock parallel prep, W1-fair single/bulk queues, adaptive micro-linger (`0 µs` solo), and two-phase zero-mutation per-request error isolation. Concurrent HTTP `insert one` rises `1.62×–1.65×` at 32 clients (`3,344–3,426 req/s`, halving p50 and p99), `bulk insert 100` rises `2.24×–3.92×` across 1–32 clients (up to `51,100 docs/s` with p99 `−71%` to `−82%`), and `writers_coalesced/16` rises `1.74×` to `2,839 elem/s` (`11.3×` over `durable`).
- **Refreshed `0.71.0` benchmarks and Criterion baseline ([Benchmarks](docs/benchmarks.md)).** Recorded `0.70.0 -> 0.71.0` measurements across HTTP reads/writes, `kimmy-storage`, and `kimmy-vector` in `docs/benchmarks.md` and refreshed `scripts/bench-baseline.json` across all 102 Criterion benchmarks.

## 0.70.1 - 2026-12-22

A no-wipe patch: the storage schema stays **17**, the cluster protocol stays **8**, the storage engine stays **redb 5.0.1**, and `I_EPOCH` stays **1**. Upgrades in place from 0.70.0, 0.69.x, or 0.68.x (0.68.x performs the schema 16 -> 17 upgrade on startup). Stop every member and start them all on the new build; a cluster still runs one release. See [Upgrades](docs/operations.md#upgrades).

### Fixed

- **Inline `Durability::Immediate` commits for uncontended and wave-tail writers under `storage.durability = "coalesced"` ([ADR-291](docs/decisions.md#adr-291--adaptive-group-commit-coalesced-flushes-immediately-when-uncontended-and-is-the-default-storagedurability-mode)).** In `0.70.0`, every `coalesced` transaction committed non-durably (`Durability::None`) and immediately opened a second `Durability::Immediate` `META` flush transaction (`durability_flush`) even when no other writer was active or queued, emitting extra CoW pages per fsync and roughly doubling disk write I/O on low-concurrency workloads and sequential drop purges. `WriteTxn::commit` now upgrades the transaction inline to `Durability::Immediate` whenever `!force_full_window` and `active_writers == 1`, eliminating the synthetic `META` transaction for solo writes and draining the tail of concurrent waves in one durable commit that carries all pending non-durable tickets (`<= c.issued`) to disk before releasing `writer_gate` and waking waiters. Closed two barrier-leader races in `wait_for_flush` and `flush_now` so a leader whose ticket was already flushed inline returns immediately without running a redundant `META` transaction, while preserving `kimmy_commits_grouped_total` for commits that skipped their own fsync and rode a shared flush.

## 0.70.0 - 2026-12-22

**Read before upgrading**

- **0.70.0 upgrades a 0.69.x (or 0.68.x) store in place: stop every member, copy each data directory aside, start every member on 0.70.0. No wipe, no reseed.** Storage schema stays **17**, cluster protocol stays **8**, the storage engine stays **redb 5.0.1**, and `I_EPOCH` stays **1** (0.68.x performs the schema 16 -> 17 upgrade on startup). Stop every member before starting them on 0.70.0; a cluster still runs one release. See [Upgrades](docs/operations.md#upgrades).
- **`storage.durability` now defaults to `"coalesced"` in `kimmyd` ([ADR-291](docs/decisions.md#adr-291--adaptive-group-commit-coalesced-flushes-immediately-when-uncontended-and-is-the-default-storagedurability-mode)).** Queue-aware adaptive group commit flushes immediately when uncontended (0 ms idle wait, matching solo `durable` latency over HTTP) and shares one fsync across concurrent commit waves (bounded by `commit_coalesce_ms = 5`). Every acknowledged write remains fsynced before its response returns. Operators who require one redb write transaction per commit can set `storage.durability = "durable"` explicitly.

### Changed

- **O(1) unfiltered `liveCount` and sound index-covered `count`.** Unfiltered `count` now reads the collection's maintained `liveCount` in O(1) time instead of scanning every document (`0.485 µs` vs `7.21 ms` on 10,000 documents; `233×–257×` faster whole-collection HTTP `count` at 1 client and up to `56,875 req/s` at 32 clients). Equality and range `count` filters fully covered by a non-multikey secondary index with no unkeyed documents now count index keys directly without reading or decoding document bodies (`31×–2,497×` faster across 1–5,000 matches), while soundly falling back to document scans for multikey, unkeyed, or partial-index mismatches. Includes `kimmy-summary` test cleanups.
- **Queue-aware adaptive group commit and `storage.durability = "coalesced"` default ([ADR-291](docs/decisions.md#adr-291--adaptive-group-commit-coalesced-flushes-immediately-when-uncontended-and-is-the-default-storagedurability-mode)).** Replaced `coalesced`'s unconditional 5 ms sleep with a queue-aware condvar wait on `active_writers` so an uncontended writer flushes immediately with zero idle wait while concurrent waves share a single fsync bounded by `commit_coalesce_ms = 5`. Out-of-the-box concurrent HTTP write throughput rises `1.97×–3.22×` on `insert one` (up to `2,081 req/s` at 32 clients, with p99 dropping from `138–141 ms` to `34–35 ms`) and `1.71×–3.17×` on `bulk insert 100`, while solo foreground writes under competing 500-document bulk ingest on NVMe improve `3.41×` with `−94.3%` p50 and `−83.1%` p99.
- **Zero-allocation raw-BSON vector scanning, batched HNSW candidate hydration, and single-pass SIMD similarity.** Added zero-copy live document body slicing (`doc_record_live_body`), single-pass raw-BSON vector validation and scoring with snapshot-consistent top-k hydration (`scan_vectors_and_hydrate`), raw vector iteration for HNSW graph builds and counts (`for_each_vector_raw`), batched single-transaction HNSW candidate loading (`get_vectors_by_ids`), and 4-way unrolled single-pass `similarity()` scoring. All 15 `kimmy-vector` benchmark cells improved (`exact` `10.1×–12.5×`, `approximate` `1.37×–2.38×`, `hnsw_build` `1.18×–1.40×`), cutting exact scan cost from `~35–38 µs` to `~3.1 µs` per vector.
- **Refreshed `0.70.0` benchmarks and Criterion baseline ([Benchmarks](docs/benchmarks.md)).** Recorded full `0.69.2 -> 0.70.0` before-and-after measurements (storage, vector, HTTP, and controlled writer-fairness on NVMe ext4 and `tmpfs`) in `docs/benchmarks.md` and refreshed `scripts/bench-baseline.json` across 78 Criterion benchmarks.

## 0.69.2 - 2026-12-21

A no-wipe patch: the storage schema stays **17**, the cluster protocol stays **8**, the storage engine stays **redb 5.0.1**, and `I_EPOCH` stays **1**. Upgrades in place from 0.69.1, 0.69.0, or 0.68.x (0.68.x performs the schema 16 -> 17 upgrade on startup). Stop every member and start them all on the new build; a cluster still runs one release. See [Upgrades](docs/operations.md#upgrades).

### Fixed

- **Summary worker no longer replays the entire retained oplog from `Hlc::ZERO` on cold restarts or stream recovery.** Previously, `SummaryWorker` intentionally skipped persisting `consumer_position:summary-worker` when no summary-enabled collections existed, yet opened its cluster change stream with `start_at: Some(Hlc::ZERO)` whenever no persisted position was present — causing every cold restart without summary collections (as well as expired-token and stream-invalidation recoveries) to scan and deserialize the entire retained oplog while ignoring unrelated collections. `SummaryWorker::run` now opens the change stream at the current oplog tail (`start_at: None`) whenever `resume` is `None` and immediately runs ownership discovery and targeted reconciliation over summary-enabled collections only, eliminating cold-restart oplog I/O amplification while keeping idle stores free of needless metadata writes.

## 0.69.1 - 2026-12-21

A no-wipe patch: the storage schema stays **17**, the cluster protocol stays **8**, the storage engine stays **redb 5.0.1**, and `I_EPOCH` stays **1**. Upgrades in place from 0.69.0 or 0.68.x (0.68.x performs the schema 16 -> 17 upgrade on startup). Stop every member and start them all on the new build; a cluster still runs one release. See [Upgrades](docs/operations.md#upgrades).

### Fixed

- **Push-notify early pull wakes now defer while the local drop purger is actively removing chunks of a dropped collection.** Previously, inbound `Notify` hints for concurrent peer writes could wake the replication pull loop on nearly every individual remote write during a large collection drop purge, fragmenting replication into tiny single-entry commits that contended with `drop_purger` for the single writer lock. While an active drop-purger chunk loop (`purge_one` or `scan_one`) is running, early push-notify pull wakes pause so incoming replicated writes coalesce onto the periodic `cluster.sync_interval` tick; normal sub-100ms push-notify wake-ups resume immediately once the active purge finishes, and remain unchanged whenever no purge is active or when the purger is only waiting on a `PURGE_NOT_BEFORE` deferral.

## 0.69.0 - 2026-12-21

**Read before upgrading**

- **0.69.0 upgrades a 0.68.x store in place: stop every member, copy each data directory aside, start every member on 0.69.0. No wipe, no reseed.** A cluster still runs one release — stop every member before starting them on 0.69.0. See [Upgrades](docs/operations.md#upgrades).
- **Storage schema moves 16 -> 17** (in-place, zero-rewrite upgrade from 0.68.x — and 0.67.x, which also writes schema 16 — adding optional `summary` collection metadata; existing collections default to `summary: null`). Startup refuses any pre-existing collection whose name ends in `.__summaries` or contains `.__summaries.` without modifying the store; rename or drop any colliding collection on 0.68.x before upgrading. There is no downgrade: 0.68.x refuses an upgraded schema-17 store or backup taken after the upgrade, writing nothing to it; rollback restores a pre-upgrade 0.68.x backup on 0.68.x.
- **Cluster protocol stays 8**, the storage engine stays **redb 5.0.1**, and `I_EPOCH` stays **1**.
- **New optional `[summary]` configuration section and `--disable-summary-worker` flag** ([Configuration](docs/operations.md#configuration), [Summaries](docs/summaries.md)): controls worker enablement, per-node concurrency (`max_concurrent_calls`), majority-visibility spend guard (`require_majority`, default `true`), provider egress policy (`allowed_key_env`, `allowed_hosts`, `endpoints_locked`), and server-side `[summary.providers.<name>]` profiles.
- **Fourteen new Prometheus metrics** (`kimmy_summary_*`, with matching OTLP instruments) plus `summary_worker` task progress and supervision series.

### Added

- **LLM-maintained summary shadows (`{coll}.__summaries`) with coverage-verified hybrid compaction and majority-visibility spend guard** ([ADR-290](docs/decisions.md), [Summaries](docs/summaries.md), [HTTP API](docs/http-api.md), [MCP](docs/mcp.md)).
  - **Shadow collection and grouping:** Enabling summaries on a collection via `POST /v1/db/{db}/coll/{coll}/summary` atomically creates and maintains a read-only replicated shadow collection `{coll}.__summaries` (`MergePolicy::Document`, `appendOnly: false`), inspected via `GET /v1/db/{db}/coll/{coll}/summary` and `GET /v1/db/{db}/coll/{coll}/summary/status` and disabled via `DELETE /v1/db/{db}/coll/{coll}/summary[?drop_summaries=true]`. Optional `group_by` groups source documents into one summary document per distinct valid `DocId` value (whole-collection summaries use `_id: "__all"`), with deterministic `order_by` + write-stamp ordering.
  - **Hybrid compaction and `MergePolicy::Field`-aware coverage algebra:** Each summary carries `configFingerprint` and `coverage` (`sourceCount`, `sourceDigest` 128-bit XOR over `live_digest::term_of`, `versionVector`, `maxHlc`). Purely additive arrivals run incremental updates up to `compaction.full_recompact_every` (default `20`), while edits (including older-stamp `field`-policy merges), deletes, TTL expirations, `group_by` moves, config changes, remote LWW regressions, and partition heals trigger deterministic full recompaction (or clean summary deletion when a group becomes empty).
  - **Structured outputs and bounded hierarchical folding:** Optional pure-JSON `output_schema` validates LLM output with one corrective retry before marking a permanent error. Oversized inputs fold recursively within explicit depth and call budgets rather than silently truncating.
  - **Majority-visibility spend guard and ownership:** Summary work is owned per collection via rendezvous hashing across live members. By default (`summary.require_majority = true`), a minority partition pauses outbound LLM calls while advancing the worker's oplog cursor and reconciles automatically when majority visibility returns.
  - **Nested vector indexing and inherited RBAC:** `{coll}.__summaries` supports server-side vector indexing (`{coll}.__summaries.__vectors`) with atomic cascading burial and HNSW cache invalidation when dropped. Summary shadows inherit the source collection's read/search/watch grants and refuse direct client writes, deletes, drops, validators, TTL/unique indexes, BYO vectors, and `$out`/`$merge` targets.
  - **MCP and observability:** Added the `get_summary_status` MCP tool, summary status fields on `describe_briefly` / collection resources, `[summary]` daemon configuration and provider profiles, and 14 `kimmy_summary_*` Prometheus metrics with matching OTLP instruments.

### Changed

- **Dependency updates:** Updated `rustls` to `0.23.49` (migrating `ServerConfig::builder()` and `ClientConfig::builder()` to `builder_with_provider()` with zero deprecation warnings), `tokio` to `1.55.0` (with `mio` `1.2.6`), `rand` to `0.10.5`, `fastembed` to `7.8.2`, `socket2` to `0.6.7`, `jsonschema` to `0.66`, and `taiki-e/install-action` to `v2.91.1`.

## 0.68.0 - 2026-12-20

**Read before upgrading**

- **0.68.0 upgrades a 0.67.x store in place: stop every member, copy each data directory aside, start every member on 0.68.0. No wipe, no reseed.** The storage schema stays **16**, the cluster protocol stays **8**, the storage engine stays **redb 5.0.1**, and `I_EPOCH` stays **1**; no configuration keys are added or changed. A cluster still runs one release — stop every member before starting them on 0.68.0. See [Upgrades](docs/operations.md#upgrades).
- **Hybrid search scoring and default RRF weights changed ([ADR-289](docs/decisions.md)).** `hybrid_search` now scores the lexical half with Okapi BM25 (`k1 = 1.2`, `b = 0.75`, Lucene non-negative IDF) and defaults RRF weights to `0.85` dense / `0.15` lexical (`min_overlap = 1`). Callers wanting the previous equal weights can pass `"weights": {"dense": 1.0, "lexical": 1.0}`.
- **mimalloc Transparent Huge Pages (`allow_thp`) disabled by default in `kimmyd` ([ADR-288](docs/decisions.md)).** `kimmyd` disables mimalloc THP at startup to prevent idle RSS refill ramps; operators who want THP enabled can opt back in with `MIMALLOC_ALLOW_THP=1`.

### Changed

- **mimalloc Transparent Huge Pages (`allow_thp`) disabled by default in `kimmyd` ([ADR-288](docs/decisions.md)).** `kimmyd` now sets mimalloc's default for `mi_option_allow_thp` to `0` before mimalloc's own process initializer runs, calling `prctl(PR_SET_THP_DISABLE, 1, ...)` on Linux and preventing `khugepaged` from refilling purged allocator holes and inflating idle RSS after load drops (`-81 MiB` during active reads and `-119 MiB` lower steady-state post-drop RSS, with throughput across write and read workloads within `±2%` noise). Operators who want Transparent Huge Pages enabled can opt back in with `MIMALLOC_ALLOW_THP=1`.
- **Okapi BM25 lexical scoring and `0.85 / 0.15` default RRF weights for `hybrid_search`** ([ADR-289](docs/decisions.md), [Vectors](docs/vectors.md#hybrid-search)). Replaced raw term-overlap scoring in the lexical half of `hybrid_search` with Okapi BM25 (`k1 = 1.2`, `b = 0.75`, Lucene non-negative IDF) computed in a single scan over admitted chunks with tenant-isolated corpus statistics (`N`, `avgdl`, `df`), compact candidate state, request-deadline ticking, and point-read hydration of the winning `<= k` chunks. Moved the default RRF fusion weights shared across REST and MCP from `1.0 / 1.0` to `0.85` dense / `0.15` lexical (`min_overlap` remains `1`); pass `"weights": {"dense": 1.0, "lexical": 1.0}` explicitly to keep equal-weight RRF.

## 0.67.0 - 2026-12-20

**Read before upgrading**

- **0.67.0 upgrades a 0.66.x store in place: stop every member, copy each data directory aside, start every member on 0.67.0. No wipe, no reseed.**
- **Storage schema moves 15 -> 16** (in-place, zero-rewrite upgrade from 0.66.x — and 0.65.x, which also writes schema 15 — adding optional `appendOnly` collection metadata; existing collections default to `appendOnly: false`). There is no downgrade: 0.66.x refuses an upgraded schema-16 store or backup taken after the upgrade, writing nothing to it. A 0.64.x store or backup (schema 14) must upgrade through 0.66.x first; 0.63.x or older is refused.
- **Cluster protocol moves 7 -> 8** (adds the best-effort `Notify` push-notify wake-up hint frame on local commit). A member refuses a peer speaking protocol 7 or earlier at the handshake; a cluster still runs one release — stop every member before starting them on 0.67.0.
- **Storage engine stays redb 5.0.1**, and `I_EPOCH` stays **1**.
- **New optional configuration keys:** `cluster.push_notify_enabled` (default `true`), `cluster.push_notify_debounce_ms` (default `25`, max `10000`), and `vector.max_semantic_subscriptions` (default `64`, must be `>= 1`).
- **New error code:** `400 append_only_collection` (`retry: "no"`). Clients keeping a closed error-code list should add it.
- **Seven new unlabelled Prometheus metrics** (with matching OTLP instruments): `kimmy_durable_cursor_lag_seconds`, `kimmy_append_only_replicated_mutation_total`, `kimmy_cluster_push_notify_sent_total`, `kimmy_cluster_push_notify_coalesced_total`, `kimmy_cluster_push_notify_woke_pull_total`, `kimmy_webhook_dead_lettered_total`, and `kimmy_webhook_dropped_total`. See [Upgrades](docs/operations.md#upgrades).

### Added

- **Server-side `filter` and `operations` on WebSocket change streams and webhooks** ([Change Streams](docs/change-streams.md#server-side-filtering-filter-and-operations), [Webhooks](docs/webhooks.md)). Collection (`/v1/db/{db}/coll/{coll}/watch`), database (`/v1/db/{db}/watch`), and cluster (`/v1/watch`) WebSocket change streams now accept optional URL-encoded `filter` and comma-separated `operations` query parameters, and webhook `POST`/`PATCH` routes (`/v1/db/{db}/coll/{coll}/webhooks` and `/v1/db/{db}/coll/{coll}/webhooks/{id}`) now accept optional `filter` predicates and in-place `PATCH` updates without rotating the signing secret or resetting delivery progress. Filters are validated upfront against depth and shared `$expr` node complexity bounds (`400 bad_request` on invalid filters or operations). On `delete` and other events without a document, KimmyDB never fabricates a pre-image: `_id`-only filters evaluate against `documentKey`, while other filters pass deletes through whenever `delete` is included in `operations`. Filtered streams advance resume tokens across skipped entries and emit lightweight `checkpoint` frames on long skipped stretches (every 100 skipped events, or after 60 s without sending a frame when another skipped event arrives) so quiet filtered consumers stay ahead of oplog retention.
- **Named durable cursors in `__kimmy.__durable_cursors`** ([Durable cursors](docs/change-streams.md#durable-cursors)). Added collection-scoped cursor management endpoints (`GET /v1/db/{db}/coll/{coll}/cursors` and `GET`/`PUT`/`DELETE /v1/db/{db}/coll/{coll}/cursors/{name}`), gated by `watch` authorization (`403 forbidden` for `read`-only callers), and `?cursor_name=<name>` on collection WebSocket `watch` streams (mutually exclusive with `resume_after`). Durable cursors are replicated bookmarks (shared across attaching clients, not work-sharded) with monotonic commit protection (`advanced: false` on older tokens), explicit `"reset": true` replacement, quiet-topic watermark refresh (`{"refresh": true}` to prevent `410 resume_token_expired` on idle collections), and replicated rewind invalidation (`invalidated: true`, `readAgain: true`, `invalidationReason: "Rewound"`, and an `invalidate` frame with `reason: "Rewound"` on watch). New gauge `kimmy_durable_cursor_lag_seconds` (OTLP `kimmy.durable_cursor.lag_seconds`) reports the bounded maximum lag in seconds across active durable cursors on each member.
- **`appendOnly` immutable collection mode and storage schema 16** ([HTTP API](docs/http-api.md), [Upgrades](docs/operations.md#upgrades)). Creating a collection with `"appendOnly": true` fixes the collection as append-only for its life and defaults `mergePolicy` to `document` when omitted. Local mutating writes (`update`, `replace`, `find_and_modify`, `$out` including replacing `$out`, `$merge`, and `delete` by callers without `ddl`) are refused across HTTP and MCP with `400 append_only_collection` (`retry: "no"`), while `insert`, `insert_many`, `ddl`-authorized `delete` (operational erasure), and TTL expiry remain permitted. Replicated writes are never refused: if a concurrent creation race before convergence delivers a replicated `update` or `replace` to an `appendOnly` collection, it is applied normally, logged at `WARN`, and counted in `kimmy_append_only_replicated_mutation_total` (OTLP `kimmy.append_only.replicated_mutation`).
- **Push-notify cross-member replication wake-up hints (cluster protocol 8)** ([Configuration](docs/operations.md#configuration)). On local commit (excluding member-local observations), members now send a best-effort authenticated `Notify` wake-up hint (`origin`, `hlc`) to peers — debounced and coalesced per peer via `cluster.push_notify_enabled` (default `true`) and `cluster.push_notify_debounce_ms` (default `25`, max `10000`), with at most one hint in flight per peer — so live peers wake their pull loops immediately when the hinted HLC is ahead of their witnessed watermark instead of waiting out `cluster.sync_interval_secs`. Periodic pull anti-entropy remains the sole correctness mechanism. Outbound cluster dials also reuse a process-wide stateless client TLS connector and enable `TCP_NODELAY` with single-write framing for small frames. New counters `kimmy_cluster_push_notify_sent_total`, `kimmy_cluster_push_notify_coalesced_total`, and `kimmy_cluster_push_notify_woke_pull_total` (OTLP `kimmy.cluster.push_notify.sent`, `kimmy.cluster.push_notify.coalesced`, `kimmy.cluster.push_notify.woke_pull`) report hint activity per member.
- **Collection-scoped semantic subscriptions on WebSocket `watch` and webhooks** ([Change Streams](docs/change-streams.md#semantic-subscriptions-semantic-and-semanticmatch), [Webhooks](docs/webhooks.md#semantic-webhooks), [Vectors](docs/vectors.md#semantic-subscriptions)). Vector-configured collections now support push `semanticMatch` subscriptions carrying either a raw `vector` or a `query` string (embedded once at handshake or registration/update via the collection's server-side provider), a mandatory `minScore` threshold, and an optional scalar `filter` evaluated with `AND` semantics. Multi-chunk documents deduplicate to at most one `semanticMatch` event per embedding write using the best-scoring chunk, emitted on the parent collection without exposing `{coll}.__vectors`. Semantic watches support full `from_start` and `resume_after` oplog replay. Changing or removing the collection's vector configuration explicitly invalidates active semantic watches and webhooks with `reason: "vectorConfigChanged"` (and marks `semanticInvalidated` in `GET /webhooks`). Semantic subscriptions require both `watch`+`search` (WebSocket) or `webhook`+`search` (webhooks) and are bounded per collection by `vector.max_semantic_subscriptions` (default `64`; `429 rate_limited` past the cap).
- **Webhook give-up policy and optional dead-letter collection** ([Webhooks](docs/webhooks.md#give-up-policy-and-dead-letter-collection-maxattempts-and-deadlettercollection)). Webhook `POST` and `PATCH` now accept optional `maxAttempts` (`>= 1`) and `deadLetterCollection` (a non-system, non-vector-shadow, non-stage collection in the same database, requiring `$out`/`$merge` permissions: `write` on an existing target, or `write` + `ddl` to create it). After `maxAttempts` consecutive delivery failures on a batch of change events, the dispatcher either inserts one dead-letter document per event under a deterministic `_id` (`dlq:{subscriptionId}:{eventId}`) before advancing progress (omitting the embedded document with `documentOmitted: true` and `omittedReason: "documentTooLarge"` when a near-16 MiB source document would exceed the document size limit) and increments `kimmy_webhook_dead_lettered_total` (OTLP `kimmy.webhook.dead_lettered`), or — when `deadLetterCollection` is omitted — logs a `WARN` per dropped event, increments `kimmy_webhook_dropped_total` (OTLP `kimmy.webhook.dropped`), and advances progress. Updating `url` or `maxAttempts` via `PATCH` resets the subscription's in-memory failure count and backoff delay.
- **Messaging contract guide and three-node `0.67.0` benchmarks** ([Messaging](docs/messaging.md), [Benchmarks](docs/benchmarks.md#messaging-and-push-notify-on-a-three-node-cluster-0670)). Added `docs/messaging.md` documenting KimmyDB's plain-word delivery, ordering, durability, retention, catch-up, failover, and scope-boundary contract, alongside fresh three-node `0.67.0` release benchmarks covering HTTP publish throughput, same- and cross-member delivery latency with push-notify on vs off, semantic subscription latency and CPU scaling across 1/10/64 subscriptions, and noisy-neighbor single-writer impact.

### Changed

- **Webhook dispatcher bounded multi-round draining per tick.** The webhook dispatcher now drains multiple 256-entry oplog windows per 2 s tick within a bounded per-subscription round cap and wall-clock drain budget (yielding between rounds and stopping immediately on catch-up, delivery failure/backoff, replacement-binding waits, or `invalidate` notices), removing the previous ~128 rows/s per-subscription ceiling. Non-system delivery windows now skip `__kimmy.__webhook_progress` entries so large numbers of quiet subscriptions cannot trigger a self-amplifying progress-write loop, and consecutive quiet or filtered-out drain windows are coalesced into a single progress/coverage commit.

## 0.66.0 - 2026-12-19

**Read before upgrading**

- **0.66.0 upgrades a 0.65.x store in place: stop every member, copy each data directory aside, start every member on 0.66.0. No wipe, no reseed.** The storage schema stays **15**, the cluster protocol stays **7**, the storage engine stays **redb 5.0.1**, and `I_EPOCH` stays **1**; no configuration keys are added or changed. A cluster still runs one release — stop every member before starting them on 0.66.0. See [Upgrades](docs/operations.md#upgrades).

### Added

- **Index-ordered scans and early-stop sorted `find` and `aggregate`.** When a non-multikey secondary index with no unkeyed documents matches a `find` query's `sort` order or an aggregation pipeline's leading `$sort` (forward or reverse, after any leading equality prefix, covering every remaining index field so `_id` tie-breaking matches an unindexed sort), `find` streams candidates directly from the index and stops after `skip + limit` matches instead of scanning every match into `TopK`, and `aggregate` elides the leading `$sort` so downstream streaming stages (such as `$skip` + `$limit` or `$group`) consume the sorted stream directly and stop early. `explain` reports `"sortByIndex": true` (`explain.sortByIndex` for `find`, `explain.source.sortByIndex` for `aggregate`) when an index satisfies the sort. Multikey indexes, indexes with unkeyed documents, partial indexes not implied by the filter, and non-uniform compound sort directions fall back automatically to in-memory sorting.
- **Sorted cursors for index-backed `find` queries.** `POST /v1/db/{db}/coll/{coll}/find` now emits and resumes stateless, node-portable `nextCursor` tokens (`[0xFF, 0x02]` additive wire framing; plain `_id` and `[0xFF, 0x01]` bound `_id` cursors are unchanged) whenever a non-multikey secondary index with no unkeyed documents satisfies the requested `sort` (including deterministic `_id` tie-breaking) and `skip` is `0`. Resuming seeks strictly past the last returned `(index_key, doc_key)` in O(1) memory across forward, reverse, and opposite-tie-direction walks, so pages never repeat and never miss unaffected documents. Passing a sorted cursor with `skip > 0`, with a changed `sort`, with a mismatched cursor kind (`_id` vs sorted), or after the backing index is dropped, recreated with a different definition, becomes multikey, or contains unkeyed documents is refused with `400 bad_request`. On replaced collections, sorted cursors carry the same swap-register binding stamp as `[0xFF, 0x01]` cursors (`400 bad_request` after a replacement flip; `503 swap_in_progress` on a lagging member). No storage schema bump (stays 15) and no cluster protocol bump (stays 7).
- **Swap register compaction under `storage.tombstone_retention_secs` ([ADR-272](docs/decisions.md)).** Retention passes now compact buried, superseded swap register history (`REGISTER`, `REGISTER_STAGES`, `REGISTER_DROPS`, and unreferenced `REGISTER_NAMES` rows) strictly older than `storage.tombstone_retention_secs` without adding new configuration knobs or bumping cluster protocol 7 or storage schema 15. Compaction skips while an inbound snapshot pull is in flight, always preserves the currently visible event, its floor event below the tombstone cutoff, any parked events, any physical still owed by the drop purger or with pending loss records, and any live or within-deadline-plus-skew stage row, preserves `OUT_LATE_FROM` before deleting superseded events (and carries `OUT_LATE_FROM` atomically on whole-database snapshots and online backups), advances `kimmy_gc_tombstone_horizon_seconds` in the same commit, and immediately refreshes `kimmy_snapshot_register_carry_bytes`. The register divergence detector gates compactable register facts strictly above the shared tombstone horizon bound while comparing applied visible heads at equal coverage at any age. New counter `kimmy_register_compacted_total{table}` (`events`, `stages`, `names`; OTLP `kimmy.register_compacted.{events,stages,names}`) reports rows compacted per member.

### Changed

- **Exact index plans in `update`, `delete`, and `find_and_modify` now stream candidates inside the write transaction ([ADR-270](docs/decisions.md), second addendum, item 11(b)).** An equality pinning every field of a secondary index (such as a queue claim `{status: "pending"}` on `{status: 1}`), or a `$in` on its last field behind equalities on the rest, now streams document keys in `_id` order straight off the index without gathering all keys upfront or drawing from the aggregation memory pool, stopping at `stop_after` or the chunk limit and seeking past the last `_id` on subsequent chunks of a `multi` write. Inexact index ranges keep the bounded gather behavior.
- **Drop purger hardening and structured hold logging.** `prioritise_purge` no longer jumps or re-enqueues the collection id that the drop purger is already actively purging, avoiding pointless segment restarts under create retries; `collection_range_is_empty` skips opening the vector-aside tables when neither side table holds rows. The purger now emits a once-a-minute blocked-chunk watchdog `INFO` line (`the drop purger is still waiting inside one chunk`), reports held-back ids on cadence between collections during long turns, caps per-id held-back lines at 10 per pass with a flood summary line, and logs `hold_state` (`none`, `deferred`, `indefinite`, `unknown`) alongside numeric `ahead_ms` instead of a mixed string field.
- **Embedding worker checkpoint advancement across filtered entries.** The embedding worker now advances its stored consumer checkpoint past entries cleanly filtered out by the change stream (such as hidden replacing-`$out` stage writes on an otherwise quiet cluster) through its existing deferred position flush, without adding commits on normal or idle turns or altering client resume-token semantics, avoiding full rescans after oplog retention collects filtered runs before a restart.
- **Unbound-stage byte measurement at start, touched-name gauge refresh, and O(1) collection-id collision checks.** On start, the supervised retention collector measures persisted unbound-stage `DOCS` bytes once in the background (including when `storage.gc_interval_secs` is `0`, fast-pathing when no unbound stages exist) so `kimmy_out_unbound_stage_bytes` reflects persisted stages promptly after restart without blocking startup or `/readyz`. Post-commit unbound-stage gauge refreshes now scan only the logical names touched by the commit instead of rescanning the full catalogue, and collection creation checks for 64-bit collection-id hash collisions in O(1) via an in-memory index seeded at open.

### Fixed

- **Vector-shadow standing rules are now enforced across vector disable (`drop_vectors=false`) and source walks.** Disabling vectors without dropping stored vectors now retires a floored empty shadow in the same transaction (or schedules a durable bounded recheck when rise-only digest watermarks exceed the floor), `CreateCollection` and snapshot restores skip creating a missing shadow already superseded by a newer disable under a drop floor, and parent/shadow snapshot page holds are tracked separately so a snapshot carrying a recreated parent without its shadow no longer spares an empty floored shadow. Emptying a shadow during a source walk now buries it on exhaustion when nothing survives above its floor (re-scanning on concurrent shadow writes and recording a parent-drop mark so unpurged rows are rediscovered across restarts).
- **Member-local oplog observations collected by retention no longer trigger snapshot loops.** Peer replication and register-detector surfaces (`AskVersions`, `AskWitnessed`, `serve_verdict_in`, digest checks, replay, catch-up, and replication lag) now advertise and compare `figure_vector` / `witnessed_figure` (excluding member-local observations such as `CollectionReplaced`) rather than raw `OPLOG_VERSIONS`, and oplog GC now tracks the highest collected replicated stamp per origin under `oplog_collected_figure:` in `META` (seeded on open from `min(OPLOG_COLLECTED, figure_vector)` for upgraded stores and restored backups) while keeping `OPLOG_COLLECTED` intact for local change streams and webhooks. A joining member now clears `catching_up` in a single snapshot and continues incremental sync even after retention collects local observations.

## 0.65.1 - 2026-12-18

A no-wipe patch: the storage schema stays **15**, the cluster protocol stays **7**, and the storage engine stays **redb 5.0**. Stop every member and start them all on the new build; a cluster still runs one release. See [Upgrades](docs/operations.md#upgrades).

### Fixed

- **Direct vector-shadow drops (`DELETE /v1/db/{db}/coll/{coll}/vector?drop_vectors=true`) now apply the same shadow standing rules as late-drop sweeps and shadow remakes.** Previously, a direct shadow drop only checked whether the drop was at or below the parent collection's creation stamp and otherwise buried the shadow unconditionally, which could leave cluster members permanently diverged when a concurrent vector-shadow write, empty-set marker, delete fact, shadow index change, or parent vector reconfiguration was stamped above the drop.
- **A snapshot page hold on a vector shadow's drop sweep is no longer forwarded into its parent collection's prerequisite sweep.** Previously, forwarding that hold could spare an empty re-dated parent collection from burial when only its vector shadow was kept by the snapshot page.

## 0.65.0 - 2026-12-18

**Read before upgrading**

- **0.65.0 upgrades a 0.64.x store in place: stop every member, copy each data directory aside, start every member on 0.65.0. No wipe, no reseed.** The storage schema is **15** and the cluster protocol is **7**. A stage's row in the register can hold the abandon that took effect on the member, which 0.64.x would read as part of the stage's name; the step to 15 changes no row (the vector records held aside included) and makes 0.64.x refuse the upgraded store, and a backup taken after the upgrade, as a newer build's, writing nothing to it. A store or backup written by 0.63 or older is refused, by name: start 0.64.x on it first. A member refuses a peer that speaks protocol 6 or keeps schema 14. See [Upgrades](docs/operations.md#upgrades).

### Added

- **A write that a replacing `$out` made late is reported: an `outReplaced` change-stream event and webhook operation** ([change streams](docs/change-streams.md#outreplaced), [webhooks](docs/webhooks.md#lost-writes-outreplaced), [ADR-272](docs/decisions.md), decision 8). A write to a collection after a replacing `$out` replaced it is not held by the new collection. The member that finds it keeps a record, replicated like any other entry, and tells its own clients once, when the replaced collection is buried on that member: the document, the lost write's stamp and the lost post-image, cut to its leading whole fields within 4096 bytes. A subscription lists `outReplaced` in `operations` to be sent it (it is never in the default list); `kimmy_out_loss_records_total{kind="late_write"}` counts the records a member minted. A tombstone of a `document` collection now keeps the `_id` of its document (a tombstone written before this release keeps none, still hides its document, and is carried as it was), and a snapshot page carries the late writes a member holds of a replaced collection. No configuration change; the storage schema is still 15.

- **A `field` collection's late writes are reported too, cell by cell** ([change streams](docs/change-streams.md#outreplaced), [webhooks](docs/webhooks.md#lost-writes-outreplaced), [ADR-272](docs/decisions.md), decision 8). A write to a `field` collection that a replacing `$out` replaced is reported as one `outReplaced` event for each cell it made (a field, a counter, an insert, a delete, or a loss the merge had already recorded), with `path`, `loser.value` (cut to the collection's `storage.loss_value_cut_bytes`) and `truncated` where a `document` collection's event has `image`. A document keeps `K` cells (`K` is `storage.loss_records_per_document` as the collection was created with it), one cell of each lost write before a second of any, newest writes first; within a write the whole document (an insert or a delete) comes first and then its fields by name, and the document's `_id` is no cell. Every member ends with the same ones whatever order the writes reached it in; a cell the window leaves out is one this member makes no record of. The report is at least once up to that bound: each of the `K` newest lost writes any member finds for a document is told by at least one event, and an older lost write may be told by no member. A late upsert that creates its document is reported whole (the insert and its values, with its counters), as two writes, its creation and its increments, which each count for the window of `K`, and a late write that only sets an empty document is reported as that cell. `kimmy_out_loss_records_dropped_total{reason="outranked"|"evicted"}` counts the records a member did not keep. A subscription or stream on a `field` collection was accepted and told nothing before; it is now told. No configuration change; the storage schema is still 15 and the cluster protocol 7.

- **Replacing `$out` for populated collections ([ADR-272](docs/decisions.md)).** An aggregation ending in `$out` whose target already holds documents now stages its output into a hidden collection inheriting the target's merge policy, conflict settings, validator, and indexes, then atomically swaps the logical name to the stage in one replicated binding (`BindCollection`). A replacing `$out` may read its own target (the self-read refusal stays for `$merge` and insert-only `$out` into a missing or empty target), refuses targets with a vector configuration (`400`), fails closed with `503 clock_ahead` when this member's own stamps would be refused, and carries `confirmation` on clustered `200` responses reporting each live peer's status. If the target or its database is dropped, created while absent, or has its options or indexes changed while staging runs, the stage is abandoned and the request answers the new `409 out_target_changed` (`retry: "no"`), counted in `kimmy_out_target_changed_total{what}` (`dropped`, `options`, `indexes`; OTLP `kimmy.out_target_changed.{dropped,options,indexes}`). The stage is made before the pipeline reads, so a definition made on the target while it reads is met at the bind. A stage a `$out` leaves behind (a failed request, a client that went away, a refused bind or abandon) is abandoned by its own request where it can, and otherwise handed to the member's scan of its own stages, which abandons it as soon as the member may mint again, with no restart. Clients keeping a closed error-code list should add `out_target_changed`.

- **A database's drop reports the writes it makes late on a name a replacing `$out` swapped** ([ADR-272](docs/decisions.md), decisions 6, 8 and 17; the records of [ADR-229](docs/decisions.md) and [ADR-236](docs/decisions.md) say so). A database's drop ends every stage of the name created at or below it, whole, and a write to a physical it ended that is stamped above the event that ended it (the drop, or the binding of a stage the drop had already ended) is lost and reported once, by the same record and `outReplaced` event as any other late write, on every member and in whatever order the drop, the binding and the write reach it. A member that dropped the name and made it again before it heard of the swap ends that life when it hears, and reports the writes it took into it. No configuration change.

- **Change streams of a whole database and of the whole node: `GET /v1/db/{db}/watch` and `GET /v1/watch`** ([change streams](docs/change-streams.md)). Both are WebSocket upgrades like a collection's stream, with the same query parameters (`resume_after`, `from_start`, `full_document`) and the same answers before the upgrade: `400` for a request that is no upgrade, an unknown parameter or a malformed token, `410 resume_token_expired`, `503 resume_not_yet`, and the catching-up and halted refusals; an open stream closes as a collection's does when the member starts catching up or halts, and no request deadline applies. A database's stream needs `watch` over every collection of the database (`collection: "*"`), and the node's needs `watch` over `*.*` or `admin`. Each change event of either carries `"database"` and `"collection"`, and a collection's drop does not end either. The system database `__kimmy` is kept apart as everywhere ([ADR-079](docs/decisions.md)): a wildcard grant does not reach `/v1/db/__kimmy/watch`, and the node's stream leaves out every event of `__kimmy`, and every event of a collection the member can no longer name, unless the caller may watch all of `__kimmy`; a database's stream leaves out the latter. An event is named as a listing names its collection: a name served by a hidden physical collection (the stage a replacing `$out` bound to it, or a recreated name's physical collection, [ADR-272](docs/decisions.md)) carries the name. A dropped collection cannot be named by a stream that first meets it after the drop, as a replay does, and the node's stream sends its events with no `"database"` or `"collection"`; a stream that met it before keeps naming it as it did then. **Staging traffic is never delivered** ([ADR-272](docs/decisions.md), decision 10): an entry of a hidden collection reaches either stream only while it serves its name on the member, and only if it is stamped above the bind or recreation that made it so, so neither stream sends a stage's writes made before its bind (whenever it reads them), anything of a stage that never serves its name, a bind or an abandon, or anything of the collection a bind or a recreation replaced once the member has replaced it, even to a caller who may watch `__kimmy`. A vector collection's events are carried, including while it is settling, and the vector collection of a stage or of a recreated name's physical collection is named `<name>.__vectors` where it serves the name and left out where it does not. A database that does not exist yet can be watched, deliberately. **Neither stream is ended by a collection's mark** (a sweep, a snapshot page or a repair that changes a collection with no event, [ADR-276](docs/decisions.md)), as a collection's stream is, **nor by a swap**: when a replacing `$out` binding becomes visible on this member, both streams deliver a non-terminal `collectionReplaced` event carrying `"database"`, `"collection"`, `"resumeToken"`, `"clusterTime"`, and `"bindingStamp"`, and stay open for writes to the replacement collection; a collection's mark or a recreation after a drop sends no event on either. A watcher that must be told of a mark watches each collection, whose stream ends.

- **Collection replacement invalidation (`CollectionReplaced`) and `collectionReplaced` stream events ([ADR-272](docs/decisions.md)).** When a replacing `$out` binds a new physical collection under a logical name, any open collection stream watching the replaced collection ends with a single `Invalidate{CollectionReplaced}` event and receives no raw bind entry; database and cluster streams stay open and emit one non-terminal `collectionReplaced` event (with `database`, `collection`, `resumeToken`, `clusterTime`, and `bindingStamp`) when the binding takes effect and becomes visible on this member, then continue delivering writes to the replacement collection. Every webhook subscription on the logical name — with or without a receiver token, whatever `operations` lists — is sent one `invalidate` event with `reason: "CollectionReplaced"` and `clusterTime` set to the bind's HLC after the replaced collection's last changes. Writes made into an unbound stage before the flip are never delivered to webhooks, while writes made after the flip to the visible bound stage (or to a recreated physical collection after a drop) are delivered under the logical collection name. A write into the replacement, made on a node that has the binding, that reaches another node before the binding holds the subscription's delivery there until the binding arrives, or the stage is abandoned or buried, and is then sent; the stage's staging writes are never sent and hold nothing.

- **Paged cursors are bound to a collection's visible replacement ([ADR-272](docs/decisions.md), decision 10).** On a name a replacing `$out` has replaced (or that was dropped and recreated after one), the `nextCursor` of `POST /v1/db/{db}/coll/{coll}/find`, `GET /v1/db/{db}/coll/{coll}/validator/violations` and `GET /v1/db/{db}/coll/{coll}/indexes/{name}/unkeyed` also carries the stamp of the replacement the name was served by. Once the name is served by another one, the token is refused with `400 bad_request`, the message names the collection, and the walk restarts without a cursor, so a walk no longer continues from a key of one collection in another. A member that has not yet made the replacement visible that a token was issued on, because it is behind the member that issued it, answers `503 swap_in_progress` instead, and the same request succeeds once it has caught up; so does a member that holds no replacement of the name at all, which cannot tell such a token from one for a replacement it has not yet heard of. A token stays portable across the members that serve the same replacement. A collection no replacement has touched keeps the key-only token, so a plain collection, or a whole database, that is dropped and recreated still continues an earlier token.

- **A writer abandons a stage of a replacing `$out` that it never bound ([ADR-272](docs/decisions.md), decision 9).** A member that stopped or crashed between a stage's creation and its binding abandons the stage after its next start, once the replay of its own origin has settled, if that start keeps the member's epoch. A stage of an earlier epoch is never abandoned: `kimmyd restore`, a rewind, and a wipe and rejoin each start the member under a new epoch, and the stages it made before are left as they are. Every member that meets the abandon in position with no binding of the stage below it buries the stage, and `kimmy_out_buried_total{cause="orphan"}` counts it. A stage's name is made once, for all time: the register keeps a stage's row for good, and creating a stage under a name it keeps one for is refused. A member stops minting abandons, as it stops a client's schema changes, while its own stamps would be refused. The cluster protocol moves to **7**, and a member refuses a peer that speaks an earlier one. A member put back by rolling back its volume, which keeps its epoch, can abandon a stage the others serve if every member that holds its binding is away for the replay's dwell; [operations](docs/operations.md) says what that looks like and how to recover.

- **Unbound-stage observability in `/metrics`, OTLP, and `describe` ([ADR-272](docs/decisions.md), decision 15).** Three per-member gauges, `kimmy_out_unbound_stages`, `kimmy_out_oldest_unbound_stage_age_seconds` and `kimmy_out_unbound_stage_bytes` (on OTLP as `kimmy.out_unbound_stages`, `kimmy.out_oldest_unbound_stage_age` and `kimmy.out_unbound_stage_bytes`), report the alive staging copies that no valid binding known on this member names. The age is the seconds past the oldest stage's deadline, `0` while every stage is within it, so a healthy `$out` reads `0`; the bytes are the keys and values of the stage's rows as last measured in each retention pass (the first after start; the count and the age are measured at start and after each commit that changes the register). A scrape reads what the member measured and walks no stage, however many replacing `$out`s have run. `describe` lists this member's unbound stages of the collection as `unboundStages` (physical name, creating node and epoch, creation and deadline, seconds past the deadline, documents, bytes and the removal sentence), and names the physical the name is served from as `physicalId`, the collection id in 16 lowercase hex digits. Neither is in MCP.

### Changed

- **`describe` names the logical collection**, as every other answer does, and no longer the hidden physical collection a replaced name is served from. `physicalId` carries the served physical's id.
- **A collection's stream on a name a replacing `$out` bound begins above the bind** ([change streams](docs/change-streams.md)): nothing the stage held at or below the bind is sent, `from_start` included, and a resume token stamped at or below the bind, or from a stream that began or delivered anything at or below it (every token of the collection the bind replaced), is `410 resume_token_expired`, as one from before a drop is.
- **The record of a database's drop is flushed by its own commit** under coalesced durability, as the other records a swap mints are.

### Fixed

- **A webhook whose receiver keeps a token, and has not been sent anything yet, no longer waits behind more than 256 writes it does not take until retention tells it to read again:** it walks past them a window a pass, as it does once it holds a token. Before, a write the subscription takes that came after such a run was not delivered until retention collected the run, and the receiver was then told to read the whole collection again. The same wait told a receiver that kept a token, and had been sent nothing for a retention period, to read again.

- **A TTL pass could delete documents of a collection that was dropped and recreated during the pass.** The pass checks, in the write transaction of each delete, that the collection it scanned still stands, and it compared only the collection's id. A collection's id is derived from its name, so a drop, its purge and a recreation of the name between the pass's scan and its deletes left a new collection with the old one's id, and the pass deleted the new collection's documents that matched the policy. It now also compares the collection's creation stamp, and stops the pass when the collection is not the one it scanned.

- **A TTL pass stops at once when its collection is buried mid-pass.** Each delete of a pass checks, in the write transaction that mints it, that the collection still stands. A drop, or a replacing `$out`'s flip that binds the name to a new collection, now ends the pass there, instead of minting deletes into the buried collection, and a flip forgets where the pass's scan of the buried collection stopped.

- **A transient read error on the change stream no longer ends the process.** When a storage read failed while the embedding worker was following the change stream, and the node was not stopping, the worker returned as if it had finished and the node exited. It now logs the warning `a background task failed and will retry in place`, naming the storage error that ended the stream, waits with backoff, and reopens the stream from the last position it recorded, so no document is skipped. `kimmy_task_retries_total{task="embedding_worker"}` counts each attempt.

## 0.64.1 - 2026-12-15

A no-wipe patch: the storage schema stays **14**, the cluster protocol stays **6**, and the storage engine stays **redb 5.0**. Stop every member and start them all on the new build; a cluster still runs one release. It adds log lines and changes nothing a member stores, sends or answers. See [Upgrades](docs/operations.md#upgrades).

### Added

- **The drop purger reports each purge it begins at `INFO`,** under the target `kimmy_storage::purge`. Each line names the collection id and gives the purge's totals since the purger first took it up: `rows`, `chunks`, `entries` (how many times it took the id up), `jumped` (how many times it set the id aside for a creation waiting on another), `owed_idle_waits` (how many of its idle waits found the id still owing rows, not counting waits while it held the id back in its queue for its deferral), `held_turns` and `held_back_ms` (how many of its turns found the id held back for its deferral, and for how long in all, a hold that lapses and is renewed included), `elapsed_ms`, and where that time went: `warm_ms` (reading a chunk's rows before taking the writer), `wait_ms` (waiting for the writer), `held_ms` (holding it, up to the chunk's commit), and `between_ms`, what those three do not account for (the time between chunks and between turns, and the remake of a name created again while the purge ran). Nothing is logged per chunk, and no metric changes. See [What the drop purger logs](docs/operations.md#what-the-drop-purger-logs).
  - `the drop purger is still removing an id`: at most once a minute per id, from a chunk of a purge that is running, so a long purge says how far it has got. A purge that ends within a minute logs only its end, and an idle purger never logs it.
  - `the drop purger is waiting idle while an id it began still owes rows`: at most once a minute per id, with `queued` (whether the id is in the purger's queue) and `ahead_ms` (the deferral that stands over the id: milliseconds ahead, `indefinite`, `none`, or `unknown` if the look failed). With `ahead_ms=none` the purger has gone idle while a purge it began has rows left and nothing holds it, which should never happen: the line is then **unexpected and worth reporting**, with the drop purger's lines around it and `kimmy_task_progress_age_seconds{task="drop_purger"}` over the same minutes. With a deferral, the hold stopped the purge part way.
- **`the drop purger is holding back an id that still owes rows`, at `INFO`:** a hold on a buried physical's purge that is not ending, for an id that still owes rows: one with no instant (a register carry's hold), one whose instant is more than `server.request_timeout_secs` plus a minute ahead, or one the purger has held back for more than a minute without a break however near its instant (a burial that runs again moves the instant later, so a renewed hold is never far ahead). At most once a minute per id, however many times one turn meets the id, with `ahead_ms` (or `indefinite`), `held_for_ms`, `queued` and `begun`. A short hold that clears says nothing. A held id is not work, so the purger's progress age stays fresh through such a hold while a creation of that name answers `503 collection_purging`; this line is what says so.
- **`DEBUG` lines under `kimmy_storage::purge` for each turn of the drop purger:** `the drop purger waits` at its idle wait (`queued`, `held_back`, `owed`, `owed_ids`, `wait_ms`), `the drop purger woke` (`woke_by`: `tick` or `notify`), `the drop purger takes an id` (`queued`), and `the drop purger left an id` (`ended`: `jumped` or `done`, with `queued`, the segment's `rows`, `chunks` and `elapsed_ms`, and the same split of time as above). `owed` is `-1` when its lookup failed. They are off at the default level; `RUST_LOG=info,kimmy_storage::purge=debug` turns them on. While on, each idle wait looks up the dropped collections the member still owes rows for.

### Changed

- **`removed what a dropped collection held`, the drop purger's line when a purge ends, now gives the whole purge.** Its `rows` and `elapsed_ms` covered only the purge's last stretch, after the last time a creation set the id aside, so a purge cut short by creations reported fewer rows than it removed. They now cover the whole purge, and the line carries the other totals above. It is still one line per purge that removed rows, and none for a purge that removed none. It no longer fires when a chunk comes back empty because a deferral has come to stand over the id with rows still owed: the purge has not ended, and the idle line says so. When the end is found at an idle wait rather than by the last chunk, the line comes from that wait, and `elapsed_ms` runs to it.

## 0.64.0 - 2026-12-15

**Read before upgrading**

- **0.64.0 upgrades a 0.63.x store in place: stop every member, copy each data directory aside, start every member on 0.64.0. No wipe, no reseed** ([ADR-286](docs/decisions.md#adr-286--a-store-and-a-backup-of-the-previous-release-are-upgraded-where-they-lie)). The storage schema is **14**, the cluster protocol is **6**, and the storage engine stays **redb 5.0**. Each member upgrades its store at its first start (`/readyz` phase `upgrading`, then the log line `upgraded the store`), and `kimmyd restore` upgrades a 0.63.x backup the same way. A store or backup written by 0.62 or older is refused, by name. There is no downgrade: 0.63.x refuses an upgraded store, and rolling back means putting back the copies on every member together and starting them on 0.63.x, which loses every write made after the upgrade. Never put a copy back on one member alone, under any build: to redo one member, wipe it and let it rejoin, or `kimmyd restore` a backup. A member refuses a peer that speaks protocol 5 or keeps another storage schema. A resume token issued by 0.63.x resumes on 0.64.0. See [Upgrades](docs/operations.md#upgrades).

### Added

- **A pipeline on the database that starts from `$documents`: `POST /v1/db/{db}/aggregate`.** Its first stage is `$documents`, an array of documents or an expression that gives one, and the rest is any pipeline the collection route takes: a `$lookup` or `$unionWith` reads collections of the database, and a `$merge` or `$out` writes. It needs `read` on the database, and the documents count against the pipeline's document and memory limits. `$unionWith` takes its pipeline-only form, with no `coll`, when that pipeline begins with `$documents`. `$documents` is refused anywhere else, inside a `$facet` and a `$lookup` sub-pipeline included, and a `$lookup` without `from` stays refused. See [`$documents`](docs/aggregation.md#documents).
- **`kimmy_vector_rows_aside` and `kimmy_vector_aside_total{outcome}`** (OTLP `kimmy.vector.rows_aside` and `kimmy.vector.aside.{held,stored,refused,collected}`): the vector records a member holds aside, and what became of them ([ADR-287](docs/decisions.md)).
- **`kimmy_vector_aside_unreadable_total`** (OTLP `kimmy.vector.aside_unreadable`): rows of the vector side that did not decode and were skipped. Expected 0.

### Fixed

- **The operations guide now names a replicated creation held behind the drop purger as a reason the divergence check is skipped** ([ADR-189](docs/decisions.md)). Every contact skips the check until the purge is done, those that end `caught_up` included, so `kimmy_sync_divergence_check_age_seconds` climbs for as long as the purge runs, minutes for a large collection on a slow disk, and the age alert fires. The guide says what that looks like and that it ends with the purge. Documentation only.
- **A vector set of a `field` document is no longer lost when it arrives before the write of the life it was made from.** It used to be judged against a state that did not name that life and refused for good. It now waits aside, and is offered to the ordinary order in the commit that writes the document's state, or at the next retention pass ([ADR-287](docs/decisions.md)). A set a 0.63.x member refused or lost before the upgrade is not judged again; putting that document's vectors again through the client route heals it, as on 0.63.x.
- **A set ranked below the one held that names a life the held set does not also waits aside,** until the winning set goes, a set naming both lives is stored, the lives end, or the collection goes.
- **A first insert that loses to a newer one now takes the set of its life with it,** as a delete's cleanup does.
- **The side can be non-empty at rest.** Where two lives of a document both stand (two upserts' lives do), the lower set stays aside, so `kimmy_vector_rows_aside` can read non-zero with nothing wrong. While a record waits aside, a search on that member serves the document's older set, if it holds one.
- **A whole-database snapshot and a backup carry the side;** a scoped snapshot and a converge do not. A restore starts each record's time aside again. A rewind removes the records stamped above its target and never stores a set of a life unheard of at the target.
- **The retention pass collects a record aside** with its collection, below the history bound, or, for a document the member holds no state of, once it has been aside on the member longer than the join retention plus the clock bound with no pull in flight. The records of one document are judged by the newest of them and go together. A drop of the collection removes what it held aside.

## 0.63.2 - 2026-12-14

A no-wipe patch: the storage schema stays **13** and the cluster protocol stays **5**. Stop every member and start them all on the new build; a cluster still runs one release.

### Fixed

- **`kimmy_register_state_differs_total` no longer counts a member caught in the middle of applying a change.** A replicated schema change (a collection's creation, a vector configuration and the shadow collection it makes, a validator, an index drop, a collection's drop) commits its effect before the commit that records it as seen, so a member in between sits at the same coverage as a member that has not begun it, holding a different state; 0.63.1 fixed the reverse case for a database's drop only. Two guards now cover the whole class. A member does not run the state check while it applies a sync window or batch that holds a schema change, a snapshot pull (including one a restart left part way through), or a local database drop; a window of document writes alone does not hold it back. Such skips are counted in the new `kimmy_register_state_skipped_busy_total` (`kimmy.register.state_skipped_busy` on OTLP). And a difference is counted, with its `WARN`, only when the next comparison with the same peer still finds that database different: a first difference is logged at `DEBUG` and cleared only by a comparison in which both members hashed that database and found it equal. A skip for an owed sweep, on either side, or a check that does not run leaves it; it lapses when the database is dropped here, after an hour with no comparison finding it different, or when the peer has been gone from the member list for the member grace. A real, lasting difference is still counted, one comparison later. Observe-only: no data was affected and no repair was planned.

## 0.63.1 - 2026-12-14

A no-wipe patch: the storage schema stays **13** and the cluster protocol stays **5**. Stop every member and start them all on the new build; a cluster still runs one release.

### Fixed

- **`kimmy_register_state_differs_total` no longer counts a database whose drop is still being applied.** A database's drop is witnessed in the commit that records its tombstone, and the collections it covers are then buried one commit each, on the member that drops the database and on every member that applies the drop. A state check that met a member between two of those commits found it at the same witnessed vector as a member that had finished, still holding collections the other no longer held, and counted the database as differing, against the metric's documented "Expected 0". Such a database is now skipped as one owing a sweep is, until its burials are done; a difference in any other database, or in a database whose drop is done, is still counted. Observe-only: no data was affected and no repair was planned.
## 0.63.0 - 2026-12-14

0.63.0 moves vector storage to whole-set versioning with per-life tracking and point-in-time rewind/restore support, unifies swap-register arrivals, drop facts, ended marks, and vector-shadow standing under the register function, adds a register divergence detector with an observe-only applied state hash, hidden-physical repair, and whole-database state pulls on sustained own-origin replay `BeyondHorizon` answers, and upgrades the embedded storage engine to redb 5.0.1. Its storage schema, storage engine major version, and cluster protocol all change, so it is a `0.MINOR` bump and a wipe release.

**Read before upgrading**

- **0.63.0 is a wipe release.** Stop every member, wipe each member's data directory (move it aside), start every member on 0.63.0 on an empty one, then reseed from your source of truth. The storage schema is **13**, the cluster protocol is **5**, and the storage engine is **redb 5.0.1** (upgraded from redb 4.6.0, a storage engine boundary under ADR-190): 0.63.0 refuses, by name, a data directory or a backup written by 0.62 or older and writes nothing to it, and it refuses a peer that speaks protocol 4. A cluster runs one release (ADR-127): there is no mixed-version cluster. There is no in-place rollback from a wiped 0.63.0 store to 0.62.x: rolling back requires stopping every member and restoring the pre-wipe 0.62.x data directories moved aside before the upgrade (or restoring a 0.62.x backup on 0.62.x). See [Upgrades](docs/operations.md#upgrades).

### Added

- **Vector rewind/restore and `kimmyd restore --allow-missing-vectors`.** Rewind and restore now recover refused vector sets from removal records and handle missing vector sets by document state (leaving tombstones at or above the lost version without vectors, scheduling re-embedding for server-embedded collections, and stopping to list every affected document for client-supplied or detached collections unless `--allow-missing-vectors` is passed).
- **Register divergence detector, observe-only applied state hash, hidden-physical repair door, and replay state pulls ([ADR-272](docs/decisions.md), [ADR-202](docs/decisions.md)).** Settled sync contacts now compare per-database hashes of covered swap-register facts (bindings, recreations, stage creations, and register drop rows at any age, plus tombstone-bounded drop facts) and, when both members sit at equal coverage with no collection owing a sweep, exchange an observe-only applied register state hash. Confirmed missing register facts, repeated stops at hidden physicals, existence-half holes, hidden-physical count repairs past replay, and sustained own-origin replay `BeyondHorizon` answers now plan whole-database pulls through a one-at-a-time gate (answering `503 catching_up` from the first page that arrives until no held pull is moving, even from `unknown`, and not disabled by `cluster.divergence_repair`, with a 3-strike remote failure limit and an inbound-only one-wait fallback for unreachable peers), with durable pending repair records (carried by backups), per-peer live cursor reasons, `cluster.register_repair_cooldown_secs` (default 600, at least `cluster.catch_up_wait_secs`), and a retryable `backup_to` refusal while any parked register event sits at or below the witnessed vector. New Prometheus metrics (and OTLP instruments): `kimmy_register_findings_total` (`kimmy.register.findings`), `kimmy_register_repair_failed_total` (`kimmy.register.repair_failed`), `kimmy_register_peer_lacks_total` (`kimmy.register.peer_lacks`), `kimmy_register_not_compared_total` (`kimmy.register.not_compared`), `kimmy_register_state_compared_total` (`kimmy.register.state_compared`), `kimmy_register_state_differs_total` (`kimmy.register.state_differs`), and `kimmy_snapshot_pull_age_seconds{peer}` (`kimmy.snapshot.pull_age`).

### Changed

- **A member holds one set of a document's vectors.** Every vector record carries the id of the write that made it, and the sets of a document are ordered by the version of the document they were made from and then by that id. A set that arrives from another member, by an entry, a snapshot page or a converge, that is lower than the one held is refused, and a higher one takes every record of the document with it. A write that makes fewer chunks no longer sends a delete for each chunk that goes. A document whose vectors are deleted, or put as none, keeps an empty set that no read of vectors shows, which says this version has none.
- **The cleanup after a delete removes only the vectors of the versions at or below that delete.** A vector record carries the whole stamp of the version it was made from, and the cleanup compares whole stamps: two members that mint one Hlc are ordered by node, and a write that wins that tie keeps its vectors. A member's own removal of a document's vectors (a shorter set, a cleanup, a client's `DELETE`) is a delete of each row, so a restore can put a removed chunk back and a watcher of the vector collection is told of it.
- **A client's put or delete of a document's vectors that this member cannot take yet is answered `503 document_not_here`, retry class `wait`,** where the member holds a set made from a version of the document above the one it stores, or, for a delete, holds no record of the document. Nothing is written.
- **A vector record names the lives of the document it was made from.** Under merge policy `field` a record's version is the newest write merged into the document, which can be a write to a life a delete had ended, so it does not say which life a vector is of; every record now carries `source_lives`, the whole stamp of each life alive in the state the vectors were made from, the same on every record of a set (empty under merge policy `document`). The server fills it from the same read as the version and the text; a `PUT` of vectors whose body names it is refused. A client that reads the vector collection directly sees a new field; one that writes the records of a vector collection by hand has no way to, since writes by the collection's name are refused.
- **Swap-register arrivals, drop facts, ended marks, and vector-shadow standing are unified under the register function ([ADR-272](docs/decisions.md)).** Drop facts, register drop rows, and derived ended marks replace the legacy single-slot dropped-collections table (`COLLECTIONS_DROPPED` is removed), separating drop floors from register burial marks. Every arrival (drop, database drop, stage creation, binding, recreation, creation) records its fact and settles through `register_function::fold`; the commit that appends a drop raises `definition_floor` and floors held definitions (or the post-drop row) in one transaction, and the definition probe adopts a higher `definition_floor` without raising a divergence finding. Vector shadows of plain collections follow one standing predicate and remake when a fact above the floor arrives on a standing parent; vector shadows of register-owned ids carry register ended marks and are omitted/deferred on snapshot pages. Whole-database snapshots page the register carry across pages and apply it in bounded chunks with purges held until completion, and scoped snapshots of swapped names answer `name_swapped` directly. `Redated::from` and `CollectionState::redated_from` are removed, and `is_redated` is private to the sweep and tokenless stream start.

### Removed

- **`kimmy_register_carried_drop_deferred_total` (OTLP `kimmy.register.carried_drop_deferred`).** Whole-database snapshots now filter register-owned burials on the sender and carry the swap register's facts and events paged across the pull, so the temporary deferral counter is removed; take it out of dashboards and alerts.

## 0.62.0 - 2026-12-10

0.62.0 gives a webhook receiver a token of its own and tells it to read again where a change cannot be sent, makes a change stream's resume on another member wait until that member holds what the client was shown, halts a host whose node has been restored elsewhere, judges a vector by what it was made from, and fixes a set of faults that left members holding different data. Its storage schema and cluster protocol change, so it is a `0.MINOR` bump and a wipe release.

**Read before upgrading**

- **0.62.0 is a wipe release.** Stop every member, wipe each member's data directory (move it aside), start every member on 0.62.0 on an empty one, then reseed from your source of truth. The storage schema is 12 and the cluster protocol is 4: 0.62.0 refuses, by name, a data directory or a backup written by 0.61 or older, and writes nothing to it, and it refuses a peer that speaks protocol 3. The storage engine is redb 4.6, which the wipe covers. A cluster runs one release (ADR-127): there is no mixed-version cluster. Rolling back is one step: restore an older backup on the older binary (or start it on the data directories you moved aside). See [Upgrades](docs/operations.md#upgrades).
- **0.63.0 will be a wipe release too.** Its storage schema is 13, and it refuses a store or a backup written by 0.62 by name, as 0.62.0 refuses one written by 0.61.
- **0.62.0 adds a containment for restored hosts, and a restore waits at its start until it is let in ([ADR-274](docs/decisions.md#adr-274--a-host-that-is-told-a-newer-epoch-of-its-node-exists-halts-and-the-newest-epoch-of-a-node-wins)).** Nothing to change when you upgrade: it rides in the wipe. What differs in operation: **a restored or rewound member does not join its cluster until the answers to its guard let it in** (a member that counts has answered, no running host of its node has, and no member that answered still lists, for its node, an address that stays silent), or it was restored with `kimmyd restore --replace`; until then it serves no client. **A single node restored with clustering and membership on and no other member in its seeds stays not ready until it is restored with `--replace`** (or a member that counts dials it), and restoring every member of a cluster needs `--replace` on one. If the node you restored from is still running and answers the restore, the restore halts itself, or with `--replace` the old host halts at its first contact. **The guard cannot see an old host that no member the restore can reach lists**: stop the old host before you restore. With `cluster.membership = false` there is no guard.
- **Before you wipe a 0.61 store: collections whose names contain `.__stg.` or `.__rc.` must be renamed on 0.61.0.** 0.62.0 reserves those names for hidden collections the server makes, and a client cannot make one; 0.61.0 let a client name a collection that way, and a reseed of such a name on 0.62.0 is refused. 0.61.0 has no rename: copy each such collection to a new name and drop the original there, then wipe. Starting 0.62.0 on a 0.61 data directory is refused as before, and the refusal now lists the collections it finds under reserved names (read without writing to the store; a store that needs repair gets the message without the list). A creation under such a name that arrives from another member with no stage's information or recreation stamp (a member whose own check was bypassed), in a replicated entry or in a snapshot page, is refused with a warning and counted in `kimmy_sync_reserved_names_refused_total` (OTLP `kimmy.sync.reserved_names_refused`) and does not stall the window or the page. A collection a client made under a name that ends with `.__vectors` needs the same rename; it is described under Changed.
- **The storage engine is redb 4.6 where it was 4.5, which is a storage boundary, and it rides in this release's wipe.** A build refuses a store whose recorded redb major.minor is not its own (ADR-190), so a build on redb 4.6 does not open a store a build on redb 4.5 wrote, nor the reverse: stop every member, wipe each member's data directory and start every member on 0.62.0 on an empty one, as the first note above says. The file format is unchanged (still 3) and nothing of redb's new multi-process modes is used. redb 4.6 starts a new database at 72 KiB instead of about 1 MiB, and its repair no longer falls back to a commit slot that failed its checksum; what a store holds is otherwise the same.

### Added

- **A webhook receiver can keep a token, so that a change of the delivering node does not leave an older document in its copy** ([ADR-285](docs/decisions.md#adr-285--a-webhook-receiver-keeps-its-own-place-and-is-told-to-read-again-where-a-change-cannot-be-sent)). Register with `"receiverToken": true`. Every delivery then says which token it starts `from` and which it leads `to`; the receiver applies it only where `from` is the token it holds, stores `to` with what it applied, and answers with `X-Kimmy-Token`. Another node continues from that token, and a receiver restored from a backup is sent what came after its own. A token is several KB in a large cluster and comes back in a response header. A listing says what a subscription waits for: `waitingOn`, `unreachable` and `dropNoticeHeld` ([Webhooks](docs/webhooks.md#keeping-a-token); the limits are under [What a webhook does not promise](docs/webhooks.md#what-a-webhook-does-not-promise)).

- **A gauge of the webhook subscriptions that are held up, `kimmy_webhook_subscriptions_stalled{cause}`:** `waiting`, where the node lacks a write the receiver was shown and sends nothing until it holds it, and `unreachable`, where the endpoint did not take the last delivery. Alert where `waiting` stays above 0 for longer than a few `cluster.sync_interval_secs`: that wait has no time limit, and it does not show in `kimmy_webhook_backlog_seconds`. A shorter one is ordinary after a takeover. On OTLP they are `kimmy.webhook.subscriptions.stalled.waiting` and `.unreachable` ([Webhooks](docs/webhooks.md#observability)).

- **A vector collection can answer `503 vectors_settling` when it is read by its name** ([ADR-231](docs/decisions.md#adr-231--a-drop-that-reaches-a-newer-life-sets-its-floor-at-the-drop-and-removes-what-that-life-took-in-of-the-one-before), addendum). While a member is making a collection over vectors it already held, or raising the floor that collection is made with over them, and has not yet checked them, and while `<collection>.__vectors` stands on a member without its collection, reads and writes of its documents **by that name**, and subscriptions to it, are refused: nothing is read or written. A schema change addressed to the name is not refused; nothing bounds how long a vector collection can stand without its collection, and dropping it by that name is the way out. It is **a new error code**, retry `wait`, with `Retry-After: 2`. Client libraries that keep a list of error codes need `vectors_settling`; until then they read its `retry` class. A search and the read of one document's vectors are answered meanwhile, leaving out what the unfinished check will remove. **A drop that reaches a member late, on a collection that stands, does not set this off:** until the member's sweep, or its pass over the vector collection, reaches a vector, a read by that name, a search or a vectors read can still answer it. Three new counters, also on OTLP: `kimmy_vector_source_refusals_total` (vector chunks refused for being made from what a drop removed), `kimmy_vector_client_vectors_removed_total` (documents whose client-written vectors were removed for it) and `kimmy_embed_removed_text_not_sent_total` (embeddings the worker did not ask the provider for). See [operations](docs/operations.md) and [vectors](docs/vectors.md#what-a-drop-removes-from-the-vectors).

- **A stored vector chunk says what it was made from.** Each carries `source_oldest`, the oldest stamp of the data of the document that its text was made from, and a chunk without the field does not read. It rides in 0.62.0's wipe. A client that reads the vector collection directly sees the field.

- **A schema change is refused with `503 clock_ahead` when this member's own changes would be held back by the rest of the cluster.** Creating or dropping a database, a collection or an index, setting a validator and configuring vectors now ask first: if this member's logical clock leads its own physical clock by more than `storage.max_clock_skew_secs`, or a live peer has said it is refusing this member's entries for their clock, nothing is written and the answer names the cause and says to retry on another member. Ordinary writes are not refused. New gauges, also on OTLP: `kimmy_clock_hlc_lead_seconds` and `kimmy_clock_own_stamps_refused_seconds`. The `Pushed` reply of the cluster protocol carries how long a peer will refuse an entry, so **the cluster protocol is 4**. See [operations](docs/operations.md).

- **A host that is told a newer epoch of its node exists halts, and stays up and not ready ([ADR-274](docs/decisions.md#adr-274--a-host-that-is-told-a-newer-epoch-of-its-node-exists-halts-and-the-newest-epoch-of-a-node-wins)).** It was ruled for 0.61.0 and lands in 0.62.0. A restore makes a second host of a node (the same node id, a newer epoch), and until now both could write. The cluster handshake now carries each member's epoch (the protocol stays 4; a handshake with none is refused by name), the newest epoch of each node wins, and a host on an older epoch of its node is told, or learns it from a peer's relayed row, and halts: it refuses every write, `/readyz` is `503 halted` with the reason, `kimmy_catching_up{reason="halted"}` is 1, every route but `/healthz`, `/readyz` and `/metrics` answers the new `503 halted` (`retry: elsewhere`), open change streams are closed with WebSocket 1001 and the reason `halted`, and its background work stops. The halt is durable (`kimmy.containment` in the data directory, and a row in the store) and the host starts halted. **Recovery:** delete the store, keep `kimmy.containment`, run `kimmyd restore`, which mints above the epoch the file names. A **restore or a rewind asks before it joins**: until the answers let it in (a member that counts has answered, no running host of its node has, and no member that answered still lists, for its node, an address that stays silent), or it was restored with `--replace`, it takes no part in membership, answers clients `503 catching_up` (`restore_guard`; `/readyz` says what it waits on in `waiting_on`, and `kimmy_catching_up{reason="restore_guard"}` is 1), does no expiry, embedding or webhook work, and runs no retention pass; the first pass is a whole interval after it is let in. That pause covers the wait only: a node that has joined and is still catching up runs retention. If a running host of its node answers, it halts itself, unless the restore was run with the new **`kimmyd restore --replace`**, which makes the restored host win and the old host halt. While nothing lets it in it waits, however long that is. Once let in it keeps its catching-up marker, or is given it, unless it is alone. A new member is not guarded, and with membership off no member is. A replay serves a restored member only the entries of epochs at or below its own, and the answer to a version request carries the newest epoch each node is known at (at most 1,024 rows). See [Operations](docs/operations.md#two-hosts-of-one-node-and-the-host-that-halts) for what it does not contain.

- **A snapshot pull with a member that has left the cluster is forgotten after 12 hours, with an `INFO` line.** A pull this member was part-way through is kept across a restart, and a pull whose peer the member list has lacked for 12 hours without a break is dropped: `a snapshot pull with a member the cluster no longer lists was forgotten`. Without it the retention pass would leave every options row alone for as long as the stored pull stood. A node that has no member list yet, as at start, forgets nothing.

### Changed

- **A webhook receiver that keeps no token is sent no document.** Its events carry `documentKey` and `documentOmitted: "noReceiverToken"`, and its `conflictResolved` events neither the winning nor the lost value. Every subscription has to be registered again after the wipe: do it with `"receiverToken": true` to be sent documents and values ([Webhooks](docs/webhooks.md#what-an-event-shows)).
- **A webhook's document event of a `field` collection is what the delivering node holds, not the write,** and a write of a dropped collection is sent with no content, as change streams do.
- **The reason a webhook gives for leaving out an oversized document or value is the token `payloadTooLarge`,** where `omittedReason` was a sentence.
- **Every webhook subscription is now sent a new event kind, `invalidate`: read the collection again, replace your copy, and go on** ([ADR-285](docs/decisions.md#adr-285--a-webhook-receiver-keeps-its-own-place-and-is-told-to-read-again-where-a-change-cannot-be-sent)). It is sent whatever `operations` lists, and cannot be listed. The subscription goes on. The reasons:
  - `CollectionDropped`: the collection was dropped. It comes after the dropped collection's own changes, and the changes of a new collection of the same name follow it. A receiver that keeps a token can be told of one drop twice, and reads again both times.
  - `EventsNotRetained`: retention has collected changes the receiver was still owed.
  - `StateApplied`: the node holds a write with no change to send for it, or a receiver that keeps a token has lost it. A new subscription can be sent one at once, and a receiver can be told when it had missed nothing.
- **Every webhook `invalidate` carries an `eventId` and a `clusterTime`.** A receiver with no token can drop an id it has already acted on: one that tells more has another id. An `invalidate` waits for the subscription's backoff as a change does.
- **Some changes are not sent to a webhook, where they would take a receiver back.** A change made before a drop that reaches the delivering node after the receiver was told of the drop is sent to no receiver. A receiver that keeps a token is also not sent, after an `invalidate` or when delivery moves to another node, an older change of a `document` collection that had already arrived there, where that node holds a newer version. As before, a write of a `document` collection that had already lost to a newer version when it reached the node is sent to neither kind. A receiver that records every version can miss one ([Webhooks](docs/webhooks.md#delivery-is-at-least-once)).
- **A change stream's resume on another member can wait: `503 resume_not_yet`, retry `wait`** ([ADR-279](docs/decisions.md#adr-279--a-resume-elsewhere-waits-until-the-member-holds-what-its-client-was-shown)). A member serves a resume from another member's token only once it holds every write that shaped a document the client was shown there (the token carries that set, `H`); until then it answers `503` with `Retry-After` and `behind`, naming the members whose writes it lacks. Nothing is lost: retry the same token. A member's own token never waits. **If the member that alone holds what the client was shown is down, every other member waits for it:** wait, or read afresh. A client should retry `resume_not_yet` with the same token, after the `Retry-After` hint. A token is longer: it carries one more vector (token version 5).
- **A change stream is ended where its collection changed with no event it was handed: `invalidate` with the new reason `StateApplied`** ([ADR-276](docs/decisions.md#adr-276--a-collection-stream-is-told-a-change-it-was-never-handed)). A snapshot page's state, a change this member already held delivered again, and a repair that gives back a write this member's own vector had claimed ([ADR-284](docs/decisions.md#adr-284--a-bare-tombstone-is-a-held-span-and-a-repair-that-gives-back-a-write-the-member-claimed-ends-its-streams)) end the collection's streams on that member; a sweep of a drop learned late ends them with `CollectionDropped`, on a collection that still stands. A resume of a chain opened before is `410`: read the collection again and open a new stream. A client takes a reason it does not know as an `invalidate`. **Open the stream first and read the collection second, on the same member.**
- **A `field` collection's change-stream event is what the member holds, not the write** ([ADR-277](docs/decisions.md#adr-277--a-field-event-is-what-the-member-holds-and-an-ended-lifes-entry-is-sent-bare)). Apply events by `_id`, not by operation name: an event carries the member's stored document, a `delete` where none stands. A resume replays the same entries, each carrying what the member holds then. **An event of a dropped life carries no document, whatever the policy** (an `insert` of an ended life has no `fullDocument`; recorded in [Deviations](docs/deviations.md)).
- **A `document` collection's resume is not sent a change of a document the member already holds a newer version of** ([ADR-280](docs/decisions.md#adr-280--a-resume-is-judged-against-the-document-the-member-stores)): it gets the newest state of each document and every change after. So "a resume on the issuing member is exact, once each" no longer holds for either policy, and a client can be sent two deletes of one document.
- **A resume is refused (`410`) where a member holds a span only as a snapshot's state above the token**, a delete it took bare from a snapshot that stopped part-way among them ([ADR-284](docs/decisions.md#adr-284--a-bare-tombstone-is-a-held-span-and-a-repair-that-gives-back-a-write-the-member-claimed-ends-its-streams)); and where the token's chain delivered something a floor in force took away (`lowest`, [ADR-278](docs/decisions.md#adr-278--a-collection-streams-token-remembers-the-oldest-thing-its-chain-delivered)).
- **A `conflictResolved` event's winner is read with the event, in the stream's own read, and a report of an ended life shows no life** ([ADR-283](docs/decisions.md#adr-283--a-conflictresolved-is-a-shown-image-and-a-report-of-an-ended-life-shows-no-life)): `winner` and the `loser`'s value are left out (`omittedReason: historyEntry`), never `null`. A resume after a `conflictResolved` can wait, as after a document event. A webhook reads the winner the same way; a receiver that keeps no token is sent neither value.
- **Deleting a document's vectors in a collection the server embeds is followed by the server's own.** `DELETE .../docs/{id}/vectors`, served by a member that holds all of the document's chunks, removes them and the embedding worker makes them again from the stored text: the vectors there are the server's. A `PUT` of no chunks does the same. A client that deleted vectors to leave a document out of search can no longer do so in such a collection. In a `byo` collection they stay deleted, as before. See [vectors](docs/vectors.md).

- **Writing a document's vectors answers with what was stored.** `PUT .../docs/{id}/vectors` answers `stored: 0` and stores nothing, with status `200`, where the document still holds data that a drop of the collection removed and this member has not yet swept. Reading one document's vectors (`GET`) answers none for a deleted document.

- **A drop is recorded under two ids, the collection's and its vector collection's, whether or not it ever had vectors.** A member keeps two drop tombstones a dropped collection where it kept one, both until retention.

- **Deleting the catching-up marker is no longer undone by lost writes a peer has already shown in this run** ([ADR-202](docs/decisions.md#adr-202--a-member-that-knows-it-is-behind-says-so-refuses-requests-and-does-no-owner-work-until-it-has-caught-up)). A loss not shown before still marks the member again, and so do a whole-database pull that begins or lands a page and a restart's replay. See [operations](docs/operations.md).

- **Every replicated creation is now served onward, one the collection's own drop refuses included ([ADR-236](docs/decisions.md#adr-236--a-databases-drop-keeps-what-is-stamped-after-it-as-a-collections-does-and-one-rule-judges-each-drop-creation-and-definition-on-every-route), item 3).** Without it, a member that took the creator's later changes from a member that had refused the creation never saw it, and could keep other creation options for the name, a merge policy among them. **For change streams:** the refused creation is now in the refusing member's log. A collection stream on a later life of the name passes over it. A collection stream opened before that member held any drop of the name delivers it as a `createCollection`, as it already did for a creation the database's drop refused.

- **A collection that was dropped and made again, or written to after a drop, now stands on every member, whatever order they met the facts in ([ADR-272](docs/decisions.md#adr-272--an-out-that-replaces-a-populated-collection-is-atomic-on-each-member-and-a-write-that-races-it-is-lost-and-reported) decision 16).** Members that met the same drop, creation and writes in different orders could end with the collection on some and not on others, and a collection created after a drop could be ended by the dropper's later clean-up. A plain collection now stands when anything of it is stamped above its floor, the later of its own drop and its database's: a document, a delete, a definition or a creation above the floor makes a gone collection again from the options row each member keeps for the name, on the entries route, the page route and at the completion of the drop's purge, and a fact at or below the floor stays history. A member that is handed a life it already holds while a drop is applied keeps the collection and answers it throughout, where it could answer *not found* until the purge finished. The retention pass removes an options row only when nothing holds it (no collection, no tombstone of the collection or its database, no names row, no snapshot pull under way); names rows are never removed. A first fetch of a collection a member cannot make is no longer held by the repair cooldown.

- **The tz database built into the date operators is 2026f where it was 2026e** (`jiff` 1.0 and `jiff-tzdb` 1.0). Cuba keeps -04 through 2027-11-07 and does not fall back to -05 on 2026-11-01, so `America/Havana` and `Cuba` read -04 on a date between those days, where they read -05 from 2026-11-01; and Brazil's 1965 and 1966 DST endings moved by an hour (1965-03-31 at 24:00, and 1966-03-01 at 01:00, where they were at 00:00), so the 21 Brazilian names (`America/Sao_Paulo`, `Brazil/East`, `America/Manaus` and the rest) read the hours between the old and the new ending differently. Nothing else a date operator reads moved: a golden file of every name's offset at 21 instants, and of 16 zones' offsets at 55, was written on 2026e and differs only in those 23 names.

- **The MCP endpoint answers `prompts/list` and `completion/complete` with JSON-RPC "method not found" (-32601), where it answered an empty list and an empty completion** (`rmcp` 3.11). The server advertises the `tools` and `resources` capabilities only, and `rmcp` 3.11 refuses by default a method whose capability is not advertised. A client that asks only for what `initialize` offered sees no change: `tools/list`, `tools/call`, `resources/list`, `resources/read` and `resources/templates/list` answer as before.

- **A name that ends with `.__vectors` is refused wherever a name is validated.** The suffix has always named the vector shadow of a collection (`orders.__vectors` holds the chunks of `orders`): the product hides it, forces its merge policy to `document` and sweeps it as chunks, so a collection a client made under such a name never worked as an ordinary one. A client's creation of a database or a collection under such a name, the name of an index a drop is addressed to, and the targets of `$out`, `$merge` and `$unionWith` are now refused with `400` (`bad_request`), like the mark `.__rc.`; only the exact suffix is reserved (`orders.vectors`, `orders__vectors` and `orders.__vectorsx` are valid). A replicated creation is unchanged: it does not validate a name, and the shadow itself is made by the system as before. 0.61.0 let a client create such a collection: a collection a client made under such a name must be renamed there (copy it to a new name and drop the original) before the wipe, or creating it again on 0.62.0, by the create-collection route, `$out` or `$merge`, is refused. The real shadow of a vector-enabled collection is not that and needs no rename: every vector-enabled collection has one on 0.61.

### Removed

- **The webhook state `invalidated`, and its `invalidReason`.** No node stops a subscription any more: one behind retention is sent an `invalidate`, `EventsNotRetained`, and goes on. A subscription that falls behind no longer has to be registered again, and a subscription to an endpoint that is gone for good stays until it is removed. The `invalidated` value of `kimmy_webhook_subscriptions{state}` and the OTLP instrument `kimmy.webhook.subscriptions.invalidated` are gone with it; take them out of dashboards and alerts.

### Fixed

- **A write that waits for the storage writer is handed it again, as it was up to 0.59.0** ([ADR-151](docs/decisions.md#adr-151--the-retention-pass-never-holds-the-writer-for-a-walk-and-a-write-waits-a-bounded-time-for-it), addendum). Since 0.60.0 a release freed the writer and woke one waiter, and a path that takes the writer in a loop (a TTL pass, a large `multi` update, an `$out`) could take it back first, time after time: the lock library dropped its hand-over in the version 0.60.0 moved to. Measured with the two library versions and nothing else changed, against a thread that held the writer for 4 ms at a time: a waiting write waited up to 15.7 s with the newer one and at most 0.024 s with the older. An insert beside a TTL pass of 1,000 documents took up to 0.29 s against 0.045 s. No write failed in those runs; a wait longer than `server.request_timeout_secs` would have been a `503 timeout`. The writer's queue now hands over by its own rule: at a release, the thread at the head of the queue is given the writer when 1 ms or more has passed since the last hand-over. Nothing to configure. Write throughput, measured on a disk of constant speed and on a laptop's own disk (ADR-151's addendum has the method): under `durable`, a loss under 5% with two writers, -3.16% (-3.37% to -2.78%) and -3.88% (-4.74% to -2.49%), and with four, -3.69% (-3.87% to -3.45%) and -4.12% (-4.52% to -3.51%), all of it time spent waiting, not more work; with one writer, a loss under 5% on the disk of constant speed, -0.17% (-0.30% to -0.02%), which can be chance, and "no loss over 5%" on the laptop's. Under `coalesced`, "no loss over 5%" with one, two and four writers on the disk of constant speed; on the laptop's disk a loss under 5% with one writer, -0.36% (-0.57% to -0.02%), and with two, -0.16% (-0.28% to -0.05%), both of which can be chance, and "no loss over 5%" with four.
- **A webhook did not send the changes a node held only as a snapshot's state, and did not say so** ([ADR-285](docs/decisions.md#adr-285--a-webhook-receiver-keeps-its-own-place-and-is-told-to-read-again-where-a-change-cannot-be-sent)). When delivery moved to such a node, nothing of a `field` collection's earlier changes in that span was sent; in a `document` collection, a document made and deleted inside the span was never reported, and a new one arrived as `replace`. 0.61.0 has both, measured at its dispatcher against a real receiver, with the change of node set up by hand; how often a running cluster gets there was not measured. The receiver is now told to read again. So it is where a repair gives a node back a write it had counted as received, and where retention removes a page's change before it could be sent.
- **A webhook could be sent an older document after a newer one,** when two nodes delivered at once, when requests crossed, or when a node that was behind took delivery over. 0.61.0 has this by reading its code; it was not run. A receiver that keeps a token no longer applies one; one that keeps none is sent no document.
- **A webhook was not told that its collection was dropped,** and a receiver that kept a copy kept the dropped documents in it. 0.61.0 has this by reading its code.
- **After `kimmyd restore --until`, a webhook receiver kept what the rewind had taken away, and was not told.** 0.61.0 had no event to tell it with. Now every receiver of a rewound database is told once to read the collection again, by an `invalidate`, with a token or without, by the rewound member and by every other member: one that joins it later, or that takes a subscription over from it, learns of the rewind from a document the rewound member leaves in `__webhook_progress` for each rewind. Nothing is waited for before that notice, so a receiver can lack a write that only a member that is down holds, until that member is back. A webhook registered after the rewind is told once too, and a webhook registered between the target and the rewind is undone with the rest of the database: register it again. A rewound member that rejoins its cluster after discarding nothing has every subscription of the cluster told once ([Webhooks](docs/webhooks.md#in-a-cluster), [ADR-285](docs/decisions.md#adr-285--a-webhook-receiver-keeps-its-own-place-and-is-told-to-read-again-where-a-change-cannot-be-sent)).
- **A change stream was not told of a removal or a page's state it was never handed** ([ADR-276](docs/decisions.md#adr-276--a-collection-stream-is-told-a-change-it-was-never-handed)). A sweep of a drop a member learned late removed or rewrote documents with no event, and in a `field` collection nothing a snapshot page brought (whole, repair or `Converge`), nor a sweep that only thinned, reached a stream: an open stream went on and a resume was served, and its client kept documents the member no longer held. 0.61.0 has both, by reading (measured on a 0.62.0 development build).
- **A `field` collection's change stream sent the writer's copy of an entry, so concurrent writes left a consumer holding what no member held**, a deleted document among them ([ADR-277](docs/decisions.md#adr-277--a-field-event-is-what-the-member-holds-and-an-ended-lifes-entry-is-sent-bare)). 0.61.0 has this fault, as measured. Webhooks sent the writer's copy too, in 0.61.0 by reading its code. A receiver that keeps a token is now sent what the delivering node holds, and one that keeps none is sent no document.
- **A `document` collection's stream resumed on another member sent an overwritten version after the newer one, and never the newer one again** ([ADR-280](docs/decisions.md#adr-280--a-resume-is-judged-against-the-document-the-member-stores)). 0.61.0 has this fault, as measured.
- **A client that read one member, opened its stream there and moved to a member that had not heard a delete was sent the insert and never the delete**, and kept a deleted document ([ADR-279](docs/decisions.md#adr-279--a-resume-elsewhere-waits-until-the-member-holds-what-its-client-was-shown), [ADR-281](docs/decisions.md#adr-281--a-resume-skips-and-hands-on-only-what-the-member-holds)): a resume now waits for what its client was shown, and skips and hands on only what the member holds. 0.61.0 has this fault, as measured.
- **A delete a member took bare from a snapshot that stopped between pages never reached a resumed stream** ([ADR-284](docs/decisions.md#adr-284--a-bare-tombstone-is-a-held-span-and-a-repair-that-gives-back-a-write-the-member-claimed-ends-its-streams)): a resume before the page now waits ([ADR-279](docs/decisions.md#adr-279--a-resume-elsewhere-waits-until-the-member-holds-what-its-client-was-shown)), and one over the bare tombstone is refused `410`. 0.61.0 has this fault, as measured.
- **A member that took a snapshot from a member whose own snapshot had been cut short could keep a deleted document and claim the older delete of it, for good** ([ADR-163](docs/decisions.md#adr-163--a-peer-may-only-deny-what-its-own-coverage-names)'s addendum): a page's carried document delete is now taken whether or not the sender's coverage names its stamp, and is refused only past the clock bound, which stops the page. A delete learned by repair is now relayed by the next repair. 0.61.0 has this fault, as measured.
- **A write whose maker was lost after one snapshot page carried it left members different for good, an update with the check reporting them equal** ([ADR-230](docs/decisions.md#adr-230--the-cut-digest-a-kept-xor-per-collection-compared-at-the-cut-two-members-have-both-processed-finds-the-lost-update-the-count-cannot-see)'s addendum, 0.62.0). The member that took the page held the write and its vectors did not rise over it, and no member could ever carry it as an entry, so it stayed above every cut the cut digest compares at: a delete deferred the collection's comparison for good (`bare_tombstone`), and an update was compared without it and found equal. 0.61.0 has this fault, as measured. **Who cures what:** a delete where the two members' counts differ is mended by the divergence check's count repair (on by default), with the carried-delete fix above: its replay, refused below the bare tombstone's span, falls back to the collection's snapshot, whose delete is now taken. A delete where the counts are equal, and an update, are mended by the cut digest: an origin whose cut has stood still for 10 minutes and at least three probes, with a record above it that neither member holds as an entry, is compared whole, and a confirmed finding plans the document repair (`cluster.divergence_repair`, on by default), which brings the write to the member that lacks it. A document that member never had is written only if young ([operations](docs/operations.md#the-cut-digest)), so after a restore or an upgrade it is left and the finding stands; with `cluster.divergence_repair` off the finding is reported and nothing is repaired. The answer to a digest ask carries two sets of origins more, within 0.62.0's protocol 4. What remains is under Known limitations.
- **Retention removes by stamp and readers read by arrival, so a change stream could pass over a write it was never sent** ([ADR-275](docs/decisions.md#adr-275--a-members-log-keeps-every-write-its-vectors-come-to-cover-marked-where-it-was-not-applied)). Removing the last arrival row let the next append reuse its position, which a caught-up stream never read; a member's own-token resume over a removed entry was accepted and never sent it; and an open stream behind a removal was not told. No arrival position is given out twice now, and every reader by arrival is told what retention removed ahead of it. 0.61.0 has this fault, as measured.
- **In a `field` collection, a change delivered again after a drop's record or floor rose cleaned the document in silence**: no stream, webhook or vector worker heard it ([ADR-276](docs/decisions.md#adr-276--a-collection-stream-is-told-a-change-it-was-never-handed)). A change stream is now ended (`StateApplied`) where that changes what a read returns, a webhook is sent an `invalidate` with the same reason, and the embedding worker is told. 0.61.0 has this fault, as measured.
- **A stream that lagged a collection's burial notices ended only where the collection was absent**, so a life kept through a drop, or a name made again before the stream looked, did not end it ([ADR-276](docs/decisions.md#adr-276--a-collection-stream-is-told-a-change-it-was-never-handed)): it ends on a re-creation too. 0.61.0 has this by reading its code (v0.61.0 watch.rs :1628-1641); not measured.
- **A report of a dropped life's loss showed that life's lost value, and a winner read from whatever stood at the name now** ([ADR-283](docs/decisions.md#adr-283--a-conflictresolved-is-a-shown-image-and-a-report-of-an-ended-life-shows-no-life)): another life's document, or `null`, which reads as deleted. Its winner and loser values are now left out (`historyEntry`). 0.61.0 has this, by reading its code; not measured. (A `conflictResolved` token now also waits for what its winner showed; 0.61.0 had no wait to compare.)
- **A member could claim a write that no member would ever send it** ([ADR-275](docs/decisions.md#adr-275--a-members-log-keeps-every-write-its-vectors-come-to-cover-marked-where-it-was-not-applied)). A member that did not log a write it superseded or refused still served later writes of the same writer, and a member that took one of those from it, in a window that ended before whatever superseded the first, was raised over the missing write. From then on no member sent it, and the two could hold different documents for good. 0.61.0 has this fault, as measured. A member's log now keeps every write its vectors come to cover, marked where it was not applied: a peer is served it and judges it for itself, and change streams, webhooks and the embedding worker pass it over. A rewind reads it where it is part of what the cluster held at the target, so a member that took two writes in the other order puts back the same one, except where a snapshot's grant or retention could have taken the write that superseded it and the rewind holds nothing live of the document below it: there it is passed over, as before. The log holds more entries than before, a window that brings only writes that lost now commits them, and a backup carries the marks. Retention keeps a collection's tombstone while the log holds an entry of that collection.

- **Concurrent edits of different fields could leave a vector of text the document no longer had** ([ADR-203](docs/decisions.md#adr-203--a-vector-record-carries-the-configuration-that-made-it), addendum). Under merge policy `field`, an edit of the embedded text that arrived after a newer edit of another field changed the text and left the record's stamp, so the stored vector read as current and the new text was never sent to the provider, on any rescan. **0.61.0 has it, measured in both orders of arrival.** Nothing detects it there; a write of the document on the member that makes the vectors mends that document. Each stored chunk now carries a fingerprint of the text it was made from (`text_fp`; a chunk without the field does not read), and a vector that arrives from another member and leaves a document's set stale brings the owner to embed again.

- **Vectors made from what a drop removed could be taken back, and searches served them** ([ADR-231](docs/decisions.md#adr-231--a-drop-that-reaches-a-newer-life-sets-its-floor-at-the-drop-and-removes-what-that-life-took-in-of-the-one-before), addendum). A member that had not heard of a collection's drop went on writing vectors of the old documents, each stamped after the drop, and a member that had dropped took them into the vector collection of the name's next life; a new vector collection also started with no floor. A vector is now judged by what it was made from, on every route that brings one (a client's write, a replicated entry, a snapshot page, a restore), a new vector collection takes its collection's floor, and a sweep of the collection removes, in the same commit, the held vectors made from what it removes or thins. A vector the server makes is then made again from what is stored. **A client's own vector (`byo`) that is removed is not made again: the document has none until the client writes one,** and each is counted and logged. **Search results can be shorter than `k` where a hit is left out. The removed text stays in the operation log and in backups until retention removes it.** On 0.61.0 a vector written after the drop from the dropped data is taken and searched (measured). **Under merge policy `field`, a document that holds only its `_id` is judged by when it was made,** so a client's vector of it made before the drop goes with the document, or is refused where the drop is heard. **Where a later write keeps such a document, it loses the vector a client wrote before that,** counted and logged like any other.

- **The embedding worker embedded the copy a replicated change carried, not the document the member stored** ([ADR-077](docs/decisions.md#adr-077--embedding-work-is-owned-per-collection-by-rendezvous-hash), addendum). Under merge policy `field` the stored document is the merge of that copy with the member's own, so the worker could send the provider text the member no longer stored, and could remove the vector of text it did store. The entry now only wakes the worker, which reads the stored document once and embeds that. 0.61.0 has this (measured). **It closes this route only:** a document that changes without a new entry in a member's log can still be left with an older vector.

- **A delete that left a document alive removed its vectors.** Under merge policy `field` a delete takes only what it had seen, and the `_id` can have been inserted again; the embedding worker removed every vector of the document on any delete. It now removes them all only where no live document stands, and otherwise those made from a version older than the delete. 0.61.0 removes all of them (read in its code).

- **Reading a deleted document's vectors could answer with them** until the embedding worker removed them. The read now answers none. 0.61.0 does not test it (read in its code).

- **A member restored from a backup could lose the vectors it had written itself and then count itself caught up.** Replaying its own writes, it passed over a vector row of a vector collection it did not yet hold as already dropped. It now waits for the vector collection to arrive, or for a snapshot page from a member that holds none.

- **The embedding worker's own change stream could pass over a change it had not seen,** where its saved position named the change as delivered and the change reached the member's log afterwards. The worker's resumed stream passes over no document change that arrives after the resume. Clients' change streams are not changed by this.

- **A collection created again while it was being dropped could end on a member without its validator, and that member never passed the creation on** ([ADR-257](docs/decisions.md#adr-257--the-jsonschema-filter-and-the-collection-validator), addendum). A replicated creation could be taken as done although a drop had taken the collection while it was applied. On 0.61.0 the member ends without the collection and passes over later writes to it, until the existence check brings it back, and still does not pass the creation on. The member now stops at such a creation and judges it again when it is next delivered; the stop is counted with the purge waits (`kimmy_sync_entries_skipped_total{reason="purge_pending"}`) and has its own log line.

- **A restart in the middle of removing a dropped collection's old records could leave them there for good** ([ADR-231](docs/decisions.md#adr-231--a-drop-that-reaches-a-newer-life-sets-its-floor-at-the-drop-and-removes-what-that-life-took-in-of-the-one-before)). A snapshot page can show that a collection a member holds is newer than a drop the member never received, and name that drop by the newer collection's floor alone. The member then removes, in chunks, what it holds of the dropped one, and until the last chunk nothing stored said that the rest was still to be removed. After a stop there the old records stayed and were served, and writes made to the dropped collection were taken in. While the removal ran, an index of the dropped collection, or one of its documents sent by a repair, could be taken in. A stop could also leave the old vectors in the collection's vector shadow, where its vectors are stored, once the collection's own part was done. 0.61.0 has this. A member now records on the collection what it has still to remove before it removes anything, treats it as the collection's floor until it is done, finishes at the next start, and does the vector shadow with it. Until it is done neither digest compares the collection. 0.62.0 opens no 0.61 store, so no store brings this with it.

- **A member could stop comparing a collection with its peers for good, so a divergence in it went unreported** ([ADR-230](docs/decisions.md#adr-230--the-cut-digest-a-kept-xor-per-collection-compared-at-the-cut-two-members-have-both-processed-finds-the-lost-update-the-count-cannot-see)). After a snapshot page ended a dropped life by the time of its drop alone, what the member kept of that was stamped with no member's id, which no comparison point could ever cover: the cut digest, the definition digest or both then deferred the collection at every contact. 0.61.0 has this. Such a stamp now counts as covered. 0.62.0 opens no 0.61 store, so no store brings this with it.

- **A member holding a whole-database snapshot pull now contacts that pull's peer while it drains other peers** ([ADR-202](docs/decisions.md#adr-202--a-member-that-knows-it-is-behind-says-so-refuses-requests-and-does-no-owner-work-until-it-has-caught-up)). The peer of such a pull was never carried from one sync round to the next, so with `cluster.fanout` peers being drained (five members at the default) it got no round: the pull neither moved nor stalled, and the member answered `503` for as long as the drain lasted. Now a sync round contacts the peer of one held pull even then, held pulls in turn.

- **A member whose whole-database snapshot pull could not move no longer refuses requests for as long as the peer stays listed ([ADR-202](docs/decisions.md#adr-202--a-member-that-knows-it-is-behind-says-so-refuses-requests-and-does-no-owner-work-until-it-has-caught-up)).** A pull whose peer refused its port, or whose every later page was cut off, held the catching-up marker and with it the `503`. A pull is now stalled once nothing has moved it for `cluster.catch_up_wait_secs` and a sync round with its peer has since ended without moving it. With no other such pull moving, where a clear rule would otherwise hold, the member serves as `unknown` with `unknown_because: "stalled_snapshot"` and `stalled_pulls` in `/readyz`, and a `WARN` says so as it starts and every ten minutes. It stays marked and does no expiry, embedding or webhook work, so a TTL index that only this member holds waits. It refuses again when a pull begins or one moves again. A round that reached the peer and failed on this member's own storage does not count against the pull: the member stays `503`, with a `WARN` naming the error, until a later failure of the peer's counts against the pull again. Also changed: deleting the marker now stands through attempts of a held pull that bring no page (before, each attempt marked the member again); a pull that has applied no page now holds the marker, a join that started again included. Three texts change in how a failure in a sync is named. Two are for a failure of a member's own storage, which read as the peer's malformed frame. The `sync round failed` log line reads `local storage:` where it read `malformed frame:`, when a pulling round fails on this member's own reads or on its apply of what the peer sent. The `reason` of a pending member in a schema change's confirmation reads the same way where the pushing member's walk of the entries it pushes fails (two reads at the head of that push still read `malformed frame:`). The third goes the other way: a peer's replayed entry that this member cannot apply for the entry's own fault counts in `kimmy_sync_serve_failures_total` as `malformed` where it counted as `local`.

- **A member that should have marked itself catching up could fail to, when the mark arrived while its marker was being cleared ([ADR-202](docs/decisions.md#adr-202--a-member-that-knows-it-is-behind-says-so-refuses-requests-and-does-no-owner-work-until-it-has-caught-up)).** The mark was dropped with the old marker, or left a marker held that did not gate the member, so it could serve requests and do owner work while behind. Deleting the marker file, the documented way out, could itself lose a mark made at that moment. A clear is now one step against a mark, a mark that is new evidence writes the marker file back if it is gone, and no clear rule is applied in a sync tick during which new evidence arrived, so a clear can come one tick later than it did.

- **A member that is handed a restarted peer's new facts block before it processes the peer's rename keeps it.** The rename dropped it with the old process's, and what waits for every live peer's block (the `Decimal128` gate, who may own expiry, webhooks and embeddings) waited for the next exchange, up to a sync interval later. A facts block now carries its sender's SWIM incarnation, and a rename keeps the block built under the identity it installs ([ADR-247](docs/decisions.md#adr-247--a-member-that-sees-a-peer-come-up-or-renamed-exchanges-facts-blocks-with-it-at-once), item 6). Where the new block does not arrive first, the wait remains.

- **A far-future entry of a `document` collection no longer drags every member's clock forward.** An entry stamped more than `storage.max_clock_skew_secs` (300 s by default) ahead of a member's clock was refused until due when it was a `field` entry, a schema change or a loss record, and applied as before when it was an entry of a `document` collection. Applying it witnessed its stamp, the logical clock has no clamp, and so one such entry (a mis-set clock is enough) moved the member's clock to it; everything that member minted afterwards sat at or above it, and every other member refused its `field` writes and schema changes until due, with every client still answered `200`. System collections are `document` collections, so the entry reached every member. Every replicated stamp is now bounded before it is witnessed, whatever its kind and the collection's merge policy, so an honest member's logical clock never leads its own physical clock by more than the bound through replication. `kimmy_sync_clock_refused_total` counts every kind. See [storage](docs/storage.md).

- **A member no longer ends the replay of its own writes before a sync round of its own has succeeded.** From 0.43.0 to 0.61.0 it could end it sooner, on what a round that then failed had answered, and from 0.45.0 on what members that dialled it had answered, while a member that was down or not yet listed had never been asked. Writes this member had lost, held only by the member not yet asked, could then stay missing on it. Where the member lost the writes without taking a new epoch, the loss could be permanent: before 0.61.0 that is every loss, a restore included; in 0.61.0 it is a loss other than by a restore or a rewind, such as a volume or disk-snapshot rollback or a crash under coalesced durability. Ending early could also let a catching-up member clear and do owner work before it had those writes, and a TTL expiry of a stale copy then deletes the newer one, which does not heal. A member whose own rounds never succeed now keeps its replay floor file, each start asks every peer again from it, and a `WARN` says why ([ADR-212](docs/decisions.md#adr-212--a-catching-up-member-is-not-cleared-while-a-member-that-owes-it-the-replay-has-neither-answered-nor-left), the 0.62.0 addendum).

- **A member no longer marks itself restored over entries its own retention removed.** Since 0.43.0 the replay of a member's own writes took any entry a peer served that the member's oplog did not hold as a write it had lost, an entry its own retention had removed included: one removed while the contact ran, or one asked for again after `storage.oplog_retention_secs` was raised, `storage.gc_interval_secs` set to 0 or the wall clock stepped back. The member then marked itself `restored`: requests refused with `503`, change streams closed, owner work off, and a `WARN` saying a peer held writes it had made and no longer held. An entry now proves a loss only above what retention has removed of its origin ([ADR-212](docs/decisions.md#adr-212--a-catching-up-member-is-not-cleared-while-a-member-that-owes-it-the-replay-has-neither-answered-nor-left), the 0.62.0 addendum on what the replay may call lost).

- **A change stream could resume past records its member had removed, or replay them** ([ADR-173](docs/decisions.md#adr-173--a-resume-token-carries-its-issuing-members-delivered-vector-and-resumes-on-any-member), addendum). A member that learns of a collection's drop from a snapshot page's floor alone removes what it held of the ended life and records no drop tombstone, and a collection stream asked the tombstone only. A resume token from before the removal was accepted, and `from_start` and `start_at` replayed the removed documents' changes. The same held for any collection made again after a drop, once the tombstone was collected. **A collection stream is now bounded by the collection's floor:** a token stamped at or below it is `410 resume_token_expired`, and no stream replays anything stamped at or below it. **Another member's token no longer resumes past a drop tombstone because its record of what was delivered covers the drop:** it must be stamped after the drop. A client that gets the `410` reads the collection again. **It does not make every accepted resume safe.** It does not reach a stream already open when a member removes records, or a client that only listed; and **a token stamped above the floor is still accepted when a client that holds a removed record presents it,** and nothing sends that client the removal. 0.61.0 has the two gaps fixed here in its stream code (read there, not run on that release). See [change streams](docs/change-streams.md).

- **jsonwebtoken 12.** A federated token whose header marks an extension critical (`crit`), or carries `"b64": false`, is refused; so is a token of the cluster's own with such a header. Before, both were verified as if the header said nothing more. A header with an empty `crit` list (`"crit": []`), which RFC 7515 forbids a producer to send, is refused as well.

- **A token of the cluster's own whose `aud` cannot be read is refused.** Before, an `aud` that was not a string or a list of strings passed where no audience was asked for. Only a holder of the cluster secret could make one.

- **A federated RS256 key below 1024 bits is refused, and one of up to 8192 bits is accepted** (the bound was 4096). A key that small can be factored.

### Known limitations

- **What a webhook does not promise** is listed in [Webhooks](docs/webhooks.md#what-a-webhook-does-not-promise): a subscription that waits without end for a write lost with the node that made it (remove it, have the receiver forget its token, register again and read the collection), a drop lost with the node that held it, a receiver that had moved to another node before a repair, a dropped collection read back in by a receiver with no token, a rewound node that leaves or stops before the others learn of its rewind, two rewinds of one node with cluster membership off, a repair of `__webhook_progress` itself, and a read from a node that lags.
- **A client that took an older document from a member whose vector was false, and moved to another member before the repair, keeps it until that document is next written** ([ADR-284](docs/decisions.md#adr-284--a-bare-tombstone-is-a-held-span-and-a-repair-that-gives-back-a-write-the-member-claimed-ends-its-streams)). The repair ends the streams on the member it repairs; it cannot reach a client already elsewhere.
- **A stream's guarantee covers what the stream showed, not what a find read.** A list from one member followed by a resume on another that is behind it can be followed by an older document ([Deviations](docs/deviations.md)).
- **A client whose last event is a delete may be refused `410` by a member holding that delete as a bare tombstone of an unfinished snapshot**, and **a member keeps such a delete's held span for good** (it only ever rises): a member that joined while documents were deleted refuses foreign tokens whose delivered figure at that origin lies between the snapshot's grant and the delete, and sends a peer that lags in that range to a snapshot ([ADR-284](docs/decisions.md#adr-284--a-bare-tombstone-is-a-held-span-and-a-repair-that-gives-back-a-write-the-member-claimed-ends-its-streams)). A `410` costs a re-read and never shows wrong data.
- **A collection's drop on a snapshot page keeps the sender's coverage gate** ([ADR-163](docs/decisions.md#adr-163--a-peer-may-only-deny-what-its-own-coverage-names)): a sender holding a drop above its coverage, its documents purged, grants coverage of writes into that collection and sends none of them. The receiver keeps the collection without them until the drop reaches it, and **for good where every holder of the drop is lost first.**
- **A write that outlives its maker only as a snapshot page's state is agreed on, not covered** ([ADR-230](docs/decisions.md#adr-230--the-cut-digest-a-kept-xor-per-collection-compared-at-the-cut-two-members-have-both-processed-finds-the-lost-update-the-count-cannot-see)'s addendum, 0.62.0). The members come to hold the same documents (Fixed, above), but no member's vector rises over the write, so a resume's wait still names the lost member, and a held span still refuses a resume from another member's token, for good.
- **Containment is not a lock ([ADR-274](docs/decisions.md#adr-274--a-host-that-is-told-a-newer-epoch-of-its-node-exists-halts-and-the-newest-epoch-of-a-node-wins)).** A host whose clock is behind a new epoch's start by more than `storage.max_clock_skew_secs` is not halted: it refuses the new host's handshake, stays up and keeps accepting writes, and no member that knows the new epoch runs a round with it, so what it writes stays on it until its clock catches up. A member that restarts before its next write forgets a newer epoch it had only heard in a handshake, and runs rounds with the older host again until its next contact with the newer one. A copied data directory or a volume rollback keeps its epoch and is not contained. A halted start of a store that lacks the `__users` or `__roles` collection (a very old backup, halted at its first start) fails closed; start it once unhalted on 0.62 tooling, or restore a newer backup. The full list is in [Operations](docs/operations.md#two-hosts-of-one-node-and-the-host-that-halts).

### Security

- **serde_json is on 1.0.157, which fixes RUSTSEC-2026-0649, RUSTSEC-2026-0650 and RUSTSEC-2026-0659** against 1.0.154; of the three only 0650, a stack overflow from a crafted JSON request body, could reach kimmyd, because axum turns on serde_json's `raw_value`.

- **RUSTSEC-2026-0387 (crypto-bigint) and RUSTSEC-2026-0620 (curve25519-dalek) no longer apply, and neither does RUSTSEC-2023-0071 (rsa).** The first two did not apply as we use and build them: 0387 needs secret operands, 0620 nightly with AVX-512.

## 0.61.0 - 2026-11-21

0.61.0 makes field-level merge the default: a collection merges concurrent writes field by field, keeps and reports what a merge lost, and tells a change stream and a webhook about it. It also gives a path through arrays one rule and a document value one order, and it lengthens every stamp, resume token and webhook event id, so it is a `0.MINOR` bump and a wipe release.

**Read before upgrading**

- **0.61.0 is a wipe release.** Stop every member, wipe each member's data directory (move it aside), start every member on 0.61.0 on an empty one, then reseed from your source of truth. The storage schema is 11 and the cluster protocol is 3: 0.61.0 refuses a store or a backup written by 0.60 or older, by name, and a peer that speaks protocol 2. The storage engine is redb 4.5, which the wipe covers. A cluster runs one release (ADR-127). See [Upgrades](docs/operations.md#upgrades).
- **A collection merges by field by default.** One created without a `mergePolicy` has policy `field`: concurrent writes of different fields both survive. Name `mergePolicy: "document"` for a collection written whole. A write to a `field` collection answers an `etag` beside the `stamp`, and `if_stamp` takes the etag there.
- **A `field` collection reports what a merge lost.** It keeps at most `K` loss records per document, each value cut (`storage.loss_records_per_document`, `storage.loss_value_cut_bytes`), and `GET .../describe` carries `conflicts`.
- **A change stream tells a `conflictResolved` event** for each loss record that enters a member's state: at least once over the members' streams, so deduplicate on `eventId`. See [Change streams](docs/change-streams.md#conflictresolved).
- **A webhook can be subscribed to `conflictResolved`.** It is opt-in through `operations`, refused with `400` on a `document` collection, and an event's `eventId` is the same on every member that sends it, so deduplicate on it.
- **Stamps, resume tokens and webhook event ids are longer.** A stamp, an `etag` and `if_stamp` are 60 characters, a resume token on three members 284, and a webhook `eventId` ends in the writer's epoch (`{hlc}-{node}-{epoch}`). A client that treats them as opaque strings changes nothing.
- **Metrics:** new are `kimmy_loss_records_refused_total{reason}` and `kimmy_conflicts_resolved_total{kind}`, with the OTLP counters `kimmy.loss_records_refused.*` and `kimmy.conflicts_resolved.*`; removed are `kimmy_sync_field_refused_total` and `kimmy.sync.field_refused`.
- **Reads and writes answer differently in many places.** Every **Changed (breaking)** entry below says what it was and what it is.
- **Rolling back** is one step: restore an older backup on the older binary (or start it on the data directories you moved aside).

**Changed (breaking): a path through an array of documents reads an element that lacks the field as `null`, in a filter, a partial index, and the keys of an index.** `{"a.c": null}` matches `{a: [{c: 5}, {d: 1}]}` and no longer matches `{a: []}`, and `{a: [1, 2]}` (an empty array and an element that is not a document contribute nothing). `$gte: null` and `$lte: null` follow an equality. A position is `0` or a digit 1-9 and digits in every read: `a.00` and `a.01` are field names in a filter, a sort, an index and a projection (an update path still writes `00` and `01` as positions), and a leaf array reached by a position is compared whole, not by its elements. `$elemMatch` takes each element as one value in its operator form, a document element included, and reads an array element as `{"0": ..}` in its field form; `arrayFilters` traverse the element; `$exists: true` records a position for the positional `$`, and a positional projection of a document without the array returns it without the field.

**Changed (breaking): an index keys an element that lacks the field, a scalar element, a nested array element, an empty array on the path and a missing parent as `null`, so a unique index collides on them.** `[{c: 5}, {d: 1}]` and a document with no `a` now collide under a unique index on `a.c`, and so do `[5]`, `[]` and `[[{c: 1}]]` with each other. A leaf `[]` is its own key and collides with another `[]` only. A position inside the array keys that element only. A sparse unique index is the partial `{$exists: true}` and keeps these `null` keys, so it refuses what the reference's sparse index accepts (a stated difference, deviations register).

**Changed: every reader of a field path takes a position by the one read rule** (`$unwind`, `$lookup` field paths and `$graphLookup`'s `connectToField`, `$densify`, `$fill`, `$setWindowFields`, the positional projection, a vector index's source field, and TTL's recheck of a document): `a.00` and `a.01` name fields there, as in a filter. An update path is unchanged, and so is `$graphLookup`'s `connectFromField`, which keeps `00` and `01` as positions. A TTL index on a path with a position never expires a replicated document that is ambiguous there (it is filed unkeyed).

**Changed (breaking): a position beside a field of that name is refused (`ambiguous_position`; the reference's 16746, "Ambiguous field name found in array").** A local write, a local `createIndex` and a build over documents refuse a document on which an index path with a position (`a.0`) is inside an array one of whose direct elements is a document holding the field `0`; a replicated arrival is filed unkeyed and announced, as for parallel arrays. A sort refuses the same shape at sort time (`find`, `find_and_modify`, `$sort`, `$setWindowFields`, `$fill`), judged on the documents the sort reads. `$sortArray` and `$push`'s `$sort` never refuse; they compare the value a path ends at whole.

**Changed (breaking): documents are ordered by the type of their values, then their names, then the values, recursively, where they were ordered by name first.** `{c: "z"}` is after `{d: 1}` now. A sort, a comparison, `$cmp`, `$min` and `$max` of every kind, a `$group` `$min` and `$max`, an update `$min` and `$max`, and the key order of an index over documents follow it. `$setWindowFields` (`sortBy`, `partitionBy`) and `$densify` (`partitionByFields`) order documents the same way (recorded: q7s4t).

**Changed (breaking): the node refuses to start with `storage.tombstone_retention_secs` shorter than `storage.oplog_retention_secs` plus `storage.max_clock_skew_secs`, and the default tombstone retention is that sum (86700 s).** It was refused below the oplog window alone. A document's version vector must outlive the oplog that can replay its entries by the most a clock can be wrong, or a replayed old entry finds nothing to lose against. A configuration that sets the two equal, as the defaults did, is refused by name; set `tombstone_retention_secs` to at least the sum.

**Changed: what a peer says about its clock is bounded by `storage.max_clock_skew_secs`, for every collection.** A replicated drop, creation or definition stamped more than the bound ahead of this node's clock, and a snapshot page that carries one, is refused until due, as an entry of a `field` collection is; a peer's claim of what it has processed (a window's coverage, a snapshot page's coverage, the vectors of a round) is believed up to the bound and no further, and a tombstone horizon ahead of this node's clock is adopted only up to the clock. A claim of far-future coverage no longer marks real entries below it as held, and a drop from the future no longer kills a collection's name and moves the clock. Counted in `kimmy_sync_clock_refused_total{origin}`. Entries and documents of a `document` collection are applied as before.

**Changed: `kimmyd restore --until` rewinds collections with merge policy `field`.** It refused any database that held one, touched or not, which with the new default policy was every default database. A document's state at the target is the join of the merge states its entries carry, so concurrent writes of different fields are both put back; a document whose missing history may reach the target (collected, or held only as a snapshot page's state) is refused by name, never guessed. The `document` policy's rule is unchanged. A member that rewound mints a new epoch at its next open, above its last, and says so in its log when that epoch starts past the default clock bound.

**Changed (breaking): a collection created without a `mergePolicy` has merge policy `field`.** It was `document`. The HTTP create route, the create command and the collection an `$out` or `$merge` stage creates all take the new default; name `mergePolicy: "document"` for a collection written whole, for large values or for write-once data. A write to a `field` collection answers an `etag` beside the `stamp`, and `if_stamp` takes the etag there. The default changes with the wipe: no existing collection changes policy, a policy is fixed at creation.

**Removed: the series `kimmy_sync_field_refused_total` and the OTLP counter `kimmy.sync.field_refused`.** They counted the snapshot documents of `field` collections a member refused while their apply was not built, and read 0 always since it was. A dashboard or an alert that names them goes blank; delete the panel.

**Before the wipe, find what 0.60.0 accepted that this release refuses.** Run on 0.60.0, per collection. (1) For each unique index on a path `arr.f` through one array, the documents with an element that is not a document or lacks `f`, plus the documents `{"arr.f": null}` matches today; more than one in total is a reseed refused at the second. Deeper paths need one `$map` per array level.

```
{$expr: {$anyElementTrue: [{$map: {input: {$cond: [{$isArray: "$arr"}, "$arr", []]},
  as: "e", in: {$or: [{$ne: [{$type: "$$e"}, "object"]}, {$eq: [{$type: "$$e.f"}, "missing"]}]}}}]}}
```

(2) For each index on a path `arr.N...`, the documents whose `arr` has more than `N` elements and a document element holding the field named `N` (`"$$e.N"` reads that field in an expression); each is refused on reseed.

```
{$expr: {$and: [{$isArray: "$arr"}, {$gt: [{$size: "$arr"}, N]},
  {$anyElementTrue: [{$map: {input: "$arr", as: "e", in: {$and: [{$eq: [{$type: "$$e"}, "object"]},
  {$ne: [{$type: "$$e.N"}, "missing"]}]}}}]}]}}
```

**Changed (breaking):** a member of `$in` or `$nin` that is a document with a `$`-led key is now a `400` (`cannot nest $ under $in`), where it was compared as a document and answered `200`: `{"a": {"$in": [{"$options": "i"}]}}`, `{"$nin": [{"$gt": 1}]}`. A regular expression in one of its shapes is still a pattern, a member document of plain keys is a value, and `$eq` of the whole document is unchanged: a stored document with a `$`-led key is still found by `$eq` of that document. See [Comparison](docs/query-language.md#comparison).

**Changed:** an empty array as the value a sort reaches now sorts below `null`, as the reference orders it: first ascending, after a `MinKey` only, and second to last descending, where it sorted among the arrays, after the documents (`{"tags": 1}` over a `tags: []` came after every document, and now comes before a missing `tags` and a `null`). The same holds at any depth (`items.sku` over `items: [{sku: []}]`); an empty array that is an element of the array reached (`tags: [[]]`) still ranks as an array among the arrays. `find`, `find_and_modify`, the `$sort` stage, `$sortArray` with a key document, `$push`'s `$sort` and `$setWindowFields` order alike; the order of an index and the comparison operators are unchanged. See [Sort and projection](docs/query-language.md#sort-and-projection).

**Fixed:** the positional `$` of an update, and of a `find` projection, under an `$or` of equalities on one array took the first branch that held, where the reference takes the smallest index of an element equal to any of the values (`{$or: [{arr: 7}, {arr: 1}]}` over `[5, 1, 6, 2, 7]` writes index 1, in either order of the branches, as `{arr: {$in: [7, 1]}}` does). An `$or` of that shape beside another condition on the same array decides the position whichever is written first. An `$or` of any other shape (a range, another field, a nested `$or`, `$elemMatch`) still records from the first branch that holds, and the reference refuses it with code 2 ([Deviations](docs/deviations.md)).

**Changed:** an included dotted path left out its parent when the parent was a document that held none of the path (`{"o.zz": 1}` over `{o: {k: 1}}` answered no `o` in 0.60.0 and before, in a `find` projection and in a `$project` stage), where the reference answers `o: {}`. An included path now keeps its parent whatever it finds inside: a sub-document stays a document holding only what was selected, an array keeps one projected document per document element (empty ones included, scalar elements dropped, nested arrays walked the same way), and only a parent that is a scalar, `null` or missing is left out. A digit segment is a field name like any other.

**Fixed:** a `find` whose `limit` or `skip` was written as a double (`"limit": 2.0`) was refused with the error for a field of the wrong type, where the reference reads it as a count. A double that is not negative is now accepted and truncated toward zero, as the reference does: `2.0`, `2.5` and `2.99` are `2`, and `"skip": 2.7` skips `2`. A negative number of any type, a `NaN`, a string and `null` are still refused with a `4xx`. A double that truncates to `0` is the count `0`, so `"limit": 0.0` is the empty page `"limit": 0` is. The same holds for `?limit=2.5` and `?skip=2.5` in a query string, which were refused as text that is no integer. See [Paging](docs/query-language.md#paging).

**Fixed:** an update that wrote `o.01` and `o.1` was refused as one path written twice. Where `o` is a document, or is missing, they are two fields and both writes apply (`{"$set": {"o.01": 7, "o.1": 8}}` stores `{k: 1, "01": 7, "1": 8}`, and a missing `o` is created holding both). Where `o` is an array and both name one element, the update is still refused, now in the document it meets (`in this document`) and not when it is read. A `$push` of the same element under two spellings is refused too, where the reference applies both ([deviations](docs/deviations.md)).

**Fixed:** a `$pull` of an `$elemMatch` read an element that is an array by another rule than `find` did. `{$elemMatch: {$gt: 1}}` pulled `[[1, [2, 3]], [4]]` down to `[[1, [2, 3]]]` only where the member `[2, 3]` was taken as one value, as `find` takes it (`$pull` and `find` read a member through one function now), and an `$all` inside such a body asks each member as one whole value. A `$pull` of `{$all: [1]}` over `[1, [1, 2], [1], 2, [[1, 2]], [2, 1]]` leaves `[2, [[1, 2]]]`; the `$elemMatch` form leaves `[1, 2, [[1, 2]]]`.

**Fixed:** a replacement document whose `_id` is a Double was refused as a change of `_id` where the filter named the equal integer; it is refused by the id-type rule first (`invalid _id type "Double"`), as an upsert with the same replacement is.

**Fixed:** a sort on parallel arrays was refused for a filter of exactly `{_id: v}` unless `v` was a number. Every literal `v` but `null` reads the one document by its key and sorts nothing, in `find`, `findAndModify` and the `$match` that opens a pipeline: a string, an ObjectId, an Int64, a Double, a Decimal128, a boolean, a date, a document, a binary and the empty string. `{_id: null}`, a regular expression, `{_id: {$eq: v}}`, `{_id: {$in: [v]}}` and a second key are still refused.

**Fixed:** `$type` refused a code written as a double or a decimal and had no codes 12, 14 and 15. `{"$type": 2.0}`, `Int64(2)` and `Decimal128("2")` are now the code `2`, as the reference reads them (a fractional or non-finite code is still a `400`: `Invalid numerical type code: 2.5`). Code 14 matches a symbol and code 12 (`dbPointer`) matches nothing a client can store, where both were a `400`; code 15 and the new alias `javascriptWithScope` match code with a scope.

**Changed (breaking):** `$type` code 13 and the alias `javascript` now match code with no scope only, where they also matched code with a scope (`{"$type": 13}` and `{"$type": "javascript"}` over a stored `{$code: "x", $scope: {...}}` answered a match and now answer none; `{"$type": 15}` and `{"$type": "javascriptWithScope"}` match it). See [`$type`](docs/query-language.md#type).

**Fixed:** `{"v": {"$gte": null}}` and `{"v": {"$lte": null}}` did not match a document with no `v`, where the reference matches it with the `null` and the `[null]`, as an equality with `null` does. They now do (`$gt` and `$lt` of `null` still match nothing). A partial index whose filter is such a bound holds the documents without the field, and a query by one no longer counts as proving the field is present, so it is not answered from a partial index on `$exists`. See [Comparisons do not cross type groups](docs/query-language.md#3-comparisons-do-not-cross-type-groups).

**Fixed:** `MinKey` and `MaxKey` as the bound of `$gt`, `$gte`, `$lt` or `$lte` shared a type group with regular expressions and the code types, so `{"v": {"$gt": MinKey}}` matched only a regular expression and a `MaxKey`. A `MinKey` or `MaxKey` bound is now ordered against every type, as the reference answers it, a missing field reading as `null`: `$gt` of `MinKey` matches every document but a `MinKey` one, `$gte` of `MinKey` and `$lte` of `MaxKey` every document, `$lt` of `MaxKey` every document but a `MaxKey` one, `$lt` of `MinKey` and `$gt` of `MaxKey` none. A partial index's filter holds the same documents, a document without the field among them, and such a bound no longer proves that the field is present, so a query by it is not answered from a partial index on `$exists`. See [Comparisons do not cross type groups](docs/query-language.md#3-comparisons-do-not-cross-type-groups).

**Fixed:** a `NaN` was ordered below every number by `$lt`, `$lte`, `$gt` and `$gte`, so `{"v": {"$lt": 5}}` and `{"v": {"$lte": -Infinity}}` returned the documents holding a `NaN`, `{"v": {"$gt": NaN}}` returned every other number and `{"v": {"$gte": NaN}}` returned them and the NaNs. A NaN, a double's or a decimal's, is now ordered against no number, as the reference answers: `$lt` and `$gt` of a number leave NaN out, `$gt` and `$lt` of `NaN` match nothing, and `$gte` and `$lte` of `NaN` match the NaNs only. A sort and an index still place a NaN below `-Infinity`. A partial index's filter holds a NaN where the same filter's `find` returns it (`{v: {$lt: 5}}` no longer holds one), and a query is no longer taken to imply a bound by way of one, so a rebuild of an existing partial index drops its NaN documents. See [Comparisons do not cross type groups](docs/query-language.md#3-comparisons-do-not-cross-type-groups).

**Fixed:** `$all` is now the `$and` of one equality per member, as the reference reads it, where it asked that every member be an element of one array value. A scalar field equal to every member matches (`{"v": {"$all": [1, 1]}}` over `v: 1`; it matched nothing), a member that is an array is compared as the whole array (`{"v": {"$all": [[1, 2]]}}` over `v: [1, 2]`), `null` matches a missing field (`{"v": {"$all": [null]}}`), and over an array of documents each member may be held by a different element (`{"items.sku": {"$all": ["a", "b"]}}` over `items: [{sku: "a"}, {sku: "b"}]` and `{"a.b": {"$all": [1, 3]}}` over `[{b: [1, 2]}, {b: [3]}]`; neither matched). Regular expression and `$elemMatch` members read as in the entries above. See [Array](docs/query-language.md#array).

**Changed (breaking):** a `find` or `find_and_modify` projection whose field name is no path is now a `400`, where it answered `200`. The empty name (`{"": 1}`), a name that ends in a `.` (`{"a.": 1}`), an empty segment (`{".a": 1}`, `{"a..b": 1}`) and a segment that starts with a `$` (`{"$a": 1}`, `{"a.$a": 0}`) each answered the document's `_id` alone, or `a: []` over an array for the two with a `.`; they are now refused (`projection field "a.": FieldPath must not end with a '.'.`). The same names are refused in an exclusion. The positional `items.$` (with `0` it is refused), a `$` inside or at the end of a segment (`a.b$`), the segment `$ref` and every other name are unchanged, and a `$project` stage reads names as before. See [Sort and projection](docs/query-language.md#sort-and-projection).

**Changed (breaking):** a negative `$size` is now a `400` (`Failed to parse $size. Expected a non-negative number in: $size: -1`), where it was accepted and matched nothing. A length of zero or more, a whole double included, is unchanged; a fractional or non-numeric one was already a `400`. See [Array](docs/query-language.md#array).

**Changed (breaking):** an operator document among the members of `$all` is now a `400` (`no $ expressions in $all`), where it was compared as a literal document and answered `200` with nothing: `{"v": {"$all": [{"$eq": 1}]}}`, `[1, {"$gt": 0}]` and the like. A regular expression in one of its shapes is still a pattern, a list of `$elemMatch` documents is read as before, and a document that starts with a plain field is a value. See [Array](docs/query-language.md#array).

**Changed (breaking):** a regular expression as the operand of `$gt`, `$gte`, `$lt` or `$lte` is now a `400` (`Can't have RegEx as arg to predicate over field 'v'.`), where it was compared as a value of the group a regex shares with `MinKey` and `MaxKey` and answered `200` (`{"v": {"$gt": /a/}}` returned the `MaxKey` document, `$lte` the regexes and `MinKey`). A partial index's filter takes the same refusal. `$eq` of a regex, and a regex written as a field's value (a pattern), are unchanged. See [Comparisons do not cross type groups](docs/query-language.md#3-comparisons-do-not-cross-type-groups).

**Changed (breaking):** a `$options` with no `$regex` beside it is now a `400` (`$options needs a $regex`), where it constrained nothing and so matched every document. `{"a": {"$options": "i"}}` as the filter of a `find` or `count` returned the whole collection, and as the filter of a multi `update` or a `delete` it changed or removed all of it (a client that drops an `undefined` `$regex` while serialising is left with exactly that filter). A `$options` beside a `$regex` is the pattern's flags as before. See [Regex compatibility](docs/query-language.md#regex-compatibility).

**Fixed:** `$inc` created a missing field from `0 + operand`, so `{"$inc": {"n": -0.0}}` over a document with no `n` stored `0.0`; it now stores the operand as it is, `-0.0`, as the reference does. An `$inc` or `$mul` whose result is a double equal to the stored double is no longer written, so a stored zero keeps its sign: `{"$mul": {"n": -1}}` over `n: -0.0` leaves `-0.0` (it flipped to `0.0`, and `0.0` to `-0.0`) and counts as no change. A `NaN` result is still written.

**Fixed:** an `$inc` whose result is a `Decimal128` numerically equal to the `Decimal128` stored rewrote it, in the form of the sum (the exponent of the smaller of the two) and counted as modified. It is now no write and the stored value stays as it was, bytes included: `5000` plus `0E-2` leaves `5000`, `1.0` plus `0.00` leaves `1.0`, `1.50` plus `0` leaves `1.50`, `0E+3` plus `-0` leaves `0E+3`, `-0` plus `0` or `0E+3` leaves `-0`, and a stored decimal `5` plus the integer `0` leaves `5`. A result of another type is still written: an `Int32` `5` plus a decimal `0` is the decimal `5`, and a double `5.0` plus `0E+3` is a decimal of the same value. A `NaN` result is still written.

**Fixed:** `$pop` refused a direction written as a double: `{"$pop": {"f": 1.0}}` and `-1.0` were a `400` (`$pop requires 1 or -1`), where the reference pops the last and the first element. A double that is exactly `1` or `-1` is now a direction; every other number (`0`, `2`, `1.5`, `NaN`) is still a `400`.

**Fixed:** an upsert whose filter held an `$all` of two or more values (`{a: {$all: [5, 6]}}`) or an `$expr` (`{$expr: {$eq: ["$a", 5]}}`, alone or beside other conditions, under `$or`, `$and` or `$nor`) inserted a document seeded without them, where the reference refuses. They are now a `400` when the upsert would insert, nothing is inserted, and a filter that matches a document is unaffected: an `$all` of two values is the path matched twice (`cannot infer the fields an upsert seeds from the filter: path 'a' is matched twice`), and an `$expr` is `$expr is not allowed in the query predicate for an upsert`. An `$all` of one value still seeds.

**Changed:** an operator update that names `_id` is now judged by its result on a document that matched, where every one was a `400` at parse. `{"$set": {"_id": 1}}` over `_id: 1`, `{"$inc": {"_id": 0}}`, `$mul` by `1`, `$min` and `$max` that leave it, and a `$bit` that leaves it answer `200` and change nothing (`modified` 0); `$setOnInsert` of `_id` is skipped on a document that matched, and `{"$rename": {"y": "_id"}}` of a missing field is no change. What was refused stays refused: another value, the same number of another type in an operator (`{"$set": {"_id": NumberLong(1)}}` over the 32-bit `1`, a double, a decimal), `$unset`, a rename away from or onto `_id` of a field that is there, and a write below it (`_id.x`). A replacement and a pipeline update are as before: the same document id, stored as written, and a pipeline that removes `_id` has the stored one put back. One function judges every route (`update`, `multi`, `find_and_modify`, pipeline updates), and the storage engine refuses a post-image under another key as a last guard.

**Fixed:** an upsert refused every operator that names `_id`, where the reference applies them to the document it inserts. `{"$set": {"_id": 5}}` and `{"$setOnInsert": {"_id": 5}}` with a filter `{_id: 5}` (or `{_id: {$in: [5]}}`) now insert `{_id: 5}`; an operator that would give the document another id, or another type of the same number, is still a `400`. With a filter that pins no `_id` (`{}`, `{a: 5}`, an `_id` regex) the operators' own id is inserted, stored first: `{"$set": {"_id": 6}}`, `$setOnInsert`, `$inc`, `$min` and `$max` create it, and `$unset` leaves a generated one. The document is inserted as any insert is: an id that is no document id (a double, a document) is a `400`, and an id that already exists is `409 duplicate_key` and overwrites nothing. A document that matched is still refused `_id` in an operator, and a request that cannot upsert still refuses it when the update is parsed. `{"$rename": {"y": "_id"}}` of a field that is missing is now no change, as for any other destination, where it was a `400` before the source was looked at.

**Fixed:** an update computed from one place and wrote to another when a path met an array. The value an operator reads was found by reading a position as a field of the elements too, and by fanning out across them, while the write addresses an array by position only, so `{"$inc": {"a.3": 1}}` over `{a: [{"3": 5}]}` read 5 and wrote 6 at position 3 (`[{"3": 5}, null, null, 6]`), and `$push`, `$addToSet`, `$min`, `$max`, `$mul`, `$bit`, `$pull`, `$pullAll` and `$pop` took their starting value from a field the write never touched. The value is now read where it is written, documents by key and arrays by position only: those updates write `1`, `[7]`, `[8]`, `10`, `3`, `0` and `1` at position 3 or 1 from nothing (the position is empty), and a `$pull`, `$pullAll` or `$pop` of an empty position changes nothing. A path below an array by a field name is still refused. No request that was accepted is now refused.

**Fixed:** `$pull`, `$pullAll` and `$pop` over a path that goes through a value they cannot enter did nothing where the reference refuses: `{"$pop": {"f.a": 1}}`, `{"$pull": {"f.0": 2}}` and `{"$pullAll": {"f.0.a": [1]}}` over `f: 5`, a string or `null`, and `f.a` over an array of documents or of arrays (`f: [{a: [1, 2]}]`), answered success. They are now a `400` (`cannot use the part (a of f.a) to traverse the element`), as a `$rename` source is. A path with nothing at it (`f.a` over a missing `f`, `f.0` over `f: []`) is still no change. `{"$min": {"f.a": 3}}` over `f: [{a: 1}, {a: 2}]`, which would not write, is refused the same way, as `$max` is. `$pop` of a field that holds a string, a number, `null` or a document also did nothing; it is now a `400` (`cannot apply $pop to non-array field`), as `$pull` and `$pullAll` always were.

**Changed (breaking):** `$pull` with a document of fields now removes by query, where it removed only elements equal to the whole document, and answers `200` either way. `{"$pull": {"f": {"a": 1}}}` over `[{a: 1, b: 5}, {a: 2, b: 6}, {a: 1, b: 7}]` removed nothing and now leaves `[{a: 2, b: 6}]`: every document element the fields match is removed, whatever else it holds and in whatever field order, with the operators and dotted paths of a filter (`{a: {"$gte": 2}}`, `{"a.b": 1}`); a scalar, an array or a `null` element is never removed. Other operands answer differently too: a regular expression removes the strings it matches (it removed a stored regular expression equal to it); the empty document `{}` removes every document element (it removed the empty documents); `$and`, `$or` and `$nor` are queries on the document elements and remove no other element, a `$nor` included; a top-level `$elemMatch` removes an array element one of whose members satisfies its body and no scalar or document element (it removed matching documents and scalars); a `$not` at the top of the operand and an operator inside a logical clause are a `400` (a `$not` condition worked before). A document that mixes `$` keys with plain keys is still a `400`. **To remove the elements equal to a whole document**, field order included, write `$pullAll` with that document in the list: `{"$pullAll": {"f": [{"a": 1, "b": 5}]}}` removes `{a: 1, b: 5}` and not `{a: 1, b: 7}`, and `{"$pullAll": {"f": [{"a": 1}]}}` removes no `{a: 1, b: 5}`. A script that relied on the whole-element reading of a partial document now removes more.

**Changed (breaking):** the fields an update creates at a level are stored in a fixed order, where 0.60.0 stored them in the order the update listed them (and an upsert's after its filter's fields in the filter's order). They follow the fields the document already had and are ordered by **bytes**, except that two names that both begin with a digit from `1` to `9` are ordered by length first (the shorter first) and then by bytes. `{"$set": {"1a": 1, "10": 1, "2": 1, "010": 1}}` over `{_id: 1}` stores `_id, 010, 2, 10, 1a`; `{"$set": {"10": 1, "9": 1}}` stores `9, 10`; `1` and `-a` store `-a, 1`; `100` and `1a` store `1a, 100`. The order does not depend on the order the names are written in or on the operator that adds them (`{"$set": {"b": 1, "a": 2}, "$inc": {"c": 1}}` and the same operators in another order store the same document), at the top level, in a sub-document, in an array element and in an upsert's created document, which stores `_id`, then the filter's equality fields, then every field the update adds, sorted together. A pipeline update is not changed, and a document given as a value keeps its own order. See [Update operators](docs/query-language.md#update-operators).

**Added:** a regular expression among the members of `$in` and `$nin` is a pattern, as `$regex` is: `{"s": {"$in": [/^a/, "banana"]}}` matches the strings, and the elements of an array, that the pattern matches, together with the field equalling `"banana"`, and a stored regex equal to one of the patterns. It was a `400`. A regex literal, `{"$regex": ..., "$options": ...}` and the Extended JSON `{"$regularExpression": ...}` are all read as one; `$nin` is the exact complement of `$in`, a missing or null field included unless `null` is listed; a regex inside an array member is part of that value and matches nothing; an invalid pattern is a `400`. The same lists are read the same way in the filter of a multi update and of an upsert, which seeds nothing from them. A list with a pattern is never answered from an index. A stored document shaped exactly `{"$regex": ...}` can no longer be found through `$in` (`$eq` finds it). A regex under `$ne`, and in `$all` for now, is still a `400`.

**Added:** a regular expression among the members of `$all` is a pattern, as in `$in`: each pattern is a clause of its own that the field, or an element of an array field, must match, beside the values it must hold (`{"$all": [/^a/, /^c/]}` matches `["apple", "cherry"]`); it was a `400`. The values of an `$all` are each read over every value a path resolves to, so `{"arr.a": {"$all": [1, 2]}}` matches `arr: [{a: 1}, {a: 2}]`, and a repeated value matches a scalar that equals it. As the filter of an upsert a pattern seeds nothing, and one value beside patterns seeds as it does alone (`$all: [/^a/, "cherry"]` seeds `cherry`); two values are still the path matched twice. A regex under `$ne` stays a `400`, as it is in the reference.

**Added:** `$all` of `$elemMatch` documents: `{"items": {"$all": [{"$elemMatch": {"qty": 5}}, {"$elemMatch": {"sku": "a"}}]}}` matches a field that has an element for each, each by an element of its own (it was a `400`). The list is all `$elemMatch` or none: one that starts with an `$elemMatch` and holds a value, a document or a regex is a `400` (`$all/$elemMatch has to be consistent`), and one with a value before an `$elemMatch` is a `400` (`no $ expressions in $all`); a document with another key beside `$elemMatch` is a value. It is read the same way in the filter of a multi update and of an upsert, which seeds nothing from it. An `$elemMatch` now reads an element that is an array as one value, where it looked into it: `{"v": {"$elemMatch": {"$regex": "^a"}}}` no longer matches `["x", ["apple"]]`, and `{"$elemMatch": {"$gt": 1}}` does not match `[[2, 3]]`; and `{"$elemMatch": {}}` holds for a document or an array element and no longer for a scalar one.

**Changed:** an empty `$all` (`{"tags": {"$all": []}}`) matches no document, where it was a `400` naming the field. A find returns nothing, a `multi` update or delete by it touches nothing, an upsert by it inserts a document seeded with nothing, and `{"$not": {"$all": []}}` matches every document.

**Changed (breaking):** a malformed field name or path in an aggregation stage is now a `400` at parse, where it was applied. `$project`, `$addFields` and `$set` refuse a name that is empty, ends in a `.`, has an empty segment or a segment that starts with `$` (`{"a..b": 1}` wrote `a: {"": {b: 1}}`, `{"a.": 1}` answered the `_id` alone); `$sort` refuses such a key; a field path written as an expression (`"$"`, `"$a."`, `"$.a"`) is refused where it was read as a literal or as a missing field; `$unwind "$a."` is refused where it answered no documents. `$project {}` and `$sort {}` are refused; `$set` and `$addFields` that name a path and one inside it (`{a: 1, "a.b": 2}`) are refused where one won by the order they were written in; a `$group` output name with a `.` or a leading `$` and a `$count` name with a `.` or a leading `$` are refused. A pipeline update parses the same stages, so it refuses what it would have stored.

**Changed:** `$densify` with bounds `"partition"` puts the documents with no numeric value for the field (absent or null) at the head of their own partition, in the order they arrived, and the partitions in the order of their keys, where it put all of those documents at the head of the output (q7s4v0001, q7s4v0007, q7s4t0016, q7s4t0018). The order with `"full"` and with explicit bounds is not a promise of the reference and is unchanged ([Deviations](docs/deviations.md)); add a `$sort` to fix it.

**Changed (breaking):** `$substr` and `$substrBytes` round a Decimal128 start or length to the nearest whole number, halves to the even one (`0.5` to 0, `1.5` to 2, `2.5` to 2, `3.5` to 4, `-0.5` to 0), where they truncated it; a Double is still truncated toward zero. `{$substr: ["abcdef", 1, Decimal128("1.5")]}` is `"bc"`, where it was `"b"` (q7s4u, q7s4s0006). `$substrCP` is unchanged by this.

**Changed (breaking):** `$substrCP` takes a start and a length that are 32-bit integers in value, as the reference does: a Double or a Decimal128 with a fraction (`1.5`), or a number past 32 bits (`4294967296`, as an Int64 or a Double), is now a `400` for the start (`$substrCP: starting index cannot be represented as a 32-bit integral value: 1.5`, the reference's 34451) and for the length (34453; q7s4r0027, q7s4s0041, 0045, 0046, 0055 to 0058), where it truncated or took the value; a whole Double (`2.0`), a `Decimal128("2")` and an Int64 `2` are accepted. A start or a length that is not a number is a `400` as it was (34450, 34452). `$substr` and `$substrBytes` still accept every number (`1.5` truncated, `4294967296` as the rest of the string or an empty one, q7s4r0009, q7s4r0018, q7s4s0001 to 0040).

**Changed (breaking):** `$substrCP` with a negative length is now a `400` (`$substrCP length cannot be negative`), where it answered the rest of the string. `$substr` is unchanged: a negative length still reads as "to the end".

**Changed (breaking):** `$arrayElemAt` with an index that does not fit a 32-bit integer (an `Int64` of `2147483648`, a double of `3e9`) is now a `400` (`$arrayElemAt's second argument must be representable as a 32-bit integer`), where it answered `null`. An index within 32 bits and past the array is still `null`.

**Changed (breaking):** a date shifted by a `NaN`, an infinity or a number past the range of a long is now a `400`, where it answered a date. `$add` of a date and a `NaN` answered `1970-01-01T00:00:00Z`, and an infinity or a huge value answered the largest or smallest date; `$add` is now refused with `date overflow in $add`, `$subtract` with `Can't coerce out of range value nan to long`, and `$subtract` of `Int64.MIN` from a date with `Cannot negate the minimum duration`. A sum that overflows a long is refused too. A long past 2^53 is now added exactly, where it lost its low bits. A pipeline update that shifted a date this way stored the date; it is now refused.

**Changed (breaking):** `$divide` and `$mod` with a null or missing operand in either position now answer `null` whatever the other operand is, where `{$divide: ["s", null]}` and `{$mod: [true, null]}` were a `400` because the first operand was not a number. `$subtract` already answered this way. Two operands that are neither numbers nor null are still a `400`.

**Changed (breaking):** `$unwind` with `preserveNullAndEmptyArrays` now keeps a field that is `null` as `null`, where it removed the field as it does for `[]`. `{$unwind: {path: "$arr", preserveNullAndEmptyArrays: true}}` over `{arr: null}` answers `{arr: null}`; over `{arr: []}` it still answers a document with no `arr`, and a missing path stays missing. A later `$match` on `{arr: {$exists: true}}` sees the difference.

**Added:** `$ifNull` takes any number of arguments from two up, `[e1, ..., en, replacement]`: the first `ei` that is neither `null` nor missing, and the replacement when there is none. `{$ifNull: [null, null, 3]}` is `3` and `{$ifNull: ["$a", "$b", "x"]}` reads `$b` when `$a` is null or missing. It was a `400` for more than two arguments; one argument and none are still refused.

**Changed (breaking):** a sort whose only key is `_id` (`{_id: 1}` or `{_id: -1}`) now orders the `_id` values whole, wherever the `_id` came from (`$group`, `$sortByCount`, `$replaceWith`, `$project`, `$addFields`, `$set`) and with any stages between, where it read an array by its least element. An `_id` that is an array sorts after the documents and strings, element by element, and `[]` is the least array: `null, 2, "a", [1]` where it sorted `null, [1], 2, "a"`. The rows are the same and only their order changes, with a `$limit` after the sort and inside a `$facet` branch too. A sort with a second key, a path inside the key or another field is unchanged.

**Changed (breaking):** `$addFields`, `$set` and `$project` write a field path as the reference does, and **a pipeline update stores exactly what the stage answers**, so stored documents change. (1) A document with no operator is its dotted spelling and merges: `[{$set: {address: {city: "X"}}}]` over `{address: {city: "A", zip: "9"}}` stores `{address: {city: "X", zip: "9"}}`, where it replaced `address` and lost `zip`; `$project: {o: {p: 1}}` projects `o.p`, where it answered the constant `o: {p: 1}`. (2) Every segment is a field name and the write goes into every element of an array: `{$set: {"arr.0": 9}}` over `{arr: [1, 2]}` stores `{arr: [{"0": 9}, {"0": 9}]}`, where it stored `[9, 2]`; over `{arr: [{p: 1}]}` it stores `[{p: 1, "0": 9}]`, where it was a `400`; `{$set: {"arr.p": 9}}` over `[{p: 1}, 5]` stores `[{p: 9}, {p: 9}]`, where it was a `400`. A scalar or null before the last segment becomes a document: `{$set: {"a.b": 1}}` over `{a: 5}` stores `{a: {b: 1}}`. (3) `$$REMOVE` at a dotted path leaves `{}` where the parent was a scalar, null or missing. (4) An empty document as a value (`{$set: {o: {}}}`, `{$project: {o: {}}}`) is a `400`, where it stored `{}`.

**Changed (breaking):** a `$group` `_id` that is an object of exactly one field now reads a missing value as `null`, so `{_id: {k: "$v"}}` makes one group `{k: null}` of the documents whose `v` is `null` and of those with no `v`, where it made `{k: null}` and `{}` apart. An `_id` of two fields or more, or whose field is itself an object, is unchanged. The `_id` of a `$merge` or `$out` after such a `$group` changes from `{}` to `{k: null}`.

**Changed (breaking):** in `$lookup` a local field that is an empty array now joins as `null`, where it joined a foreign `[]` and a foreign `[[]]`: `{localField: "k"}` over `k: []` attaches the foreign documents whose `k` is `null` or `[null]` and no longer those whose `k` is `[]` or `[[]]`. A local `[[]]` still meets a foreign `[]` and a foreign `[[]]`. A document with no local field, and a foreign document with no `foreignField`, still join nothing.

**Changed (breaking):** a sort whose keys meet different arrays of one document is now a `400` (`cannot sort with keys that are parallel arrays`), as the reference refuses it, where it sorted: `{$sort: {a: 1, b: 1}}` over `{a: [1, 2], b: [3, 4]}`, an empty array among them, two arrays inside one element, in a `$sort` stage and a `find` `sort`, and with a `$limit` too. Two paths through one array (`a.x`, `a.y`), arrays in different elements and one array beside a scalar are not parallel. **Changed:** keys that read one array together sort by the tuple that comes first under the whole pattern, not by a minimum per key: `{$sort: {"a.x": 1, "a.y": 1}}` over `{a: [{x: 1, y: 2}, {x: 3, y: 0}]}` orders by `(1, 2)`. A `find` or `findAndModify` filter of exactly `{_id: <number>}` and a `$match` of exactly that at the head of a pipeline, with the `$sort` after it or only a `$skip` between, sort nothing, and so refuse nothing. A `$match` right after a `$sort` is applied before it.

**Changed (breaking):** the readers of a field path in a stage that is not an expression follow the reference. (1) `$unwind` and `$densify` read **field names only**, and a path that meets an array before its last segment is missing: `{$unwind: "$items.sku"}` over `items: [{sku: "a"}]` answers no document (the document with `preserveNullAndEmptyArrays`, and `$densify` passes it), where it was a `400`; `{$unwind: "$a.0.b"}` no longer reads `0` as a position. (2) A `$lookup` `foreignField` no longer expands an array it reached by a position (`a.0` over `[[1]]` no longer joins `1`). (3) A `$lookup` `localField` takes a digit segment as a position only when the element is a document: `a.0` over `[10, 20]` joins nothing, where it joined `10`.

**Changed (breaking):** `$substr` counts **bytes**, as `$substrBytes` does and as the reference does, where it counted code points: `{$substr: ["aéb", 1, 2]}` is `"é"`, where it was `"éb"`, and a range that splits a multi-byte character is a `400` (the reference's 28656 for a start inside one and 28657 for an end inside one, as `$substrBytes` answers: q7s4r0001 to q7s4r0003). `$substrCP` is unchanged and counts code points. Text with only ASCII characters answers as before.

**Fixed:** `{$add: [-0.0, -0.0]}` and `{$add: [-0.0]}` answered `-0.0`; they answer `0.0`, as the reference does (a product keeps its sign).

**Fixed:** `$ln` and `$log10` of a `Decimal128` `NaN` answered a decimal `NaN`; they answer a double `NaN`, as the reference does. A finite decimal still gives a decimal, and `$sqrt` and `$exp` of a decimal `NaN` stay decimal.

**Added: a `field` collection keeps at most `K` loss records per document, each value cut, and says so.** The conflicts a merge settles (`clash`, `deleteWon`, `insertLost`, `typeClash`) are kept as records in a document's merge state: the `K` records whose loser's stamp is newest, `K` set by `storage.loss_records_per_document` (default `4`, from `4` to `64`), each lost value cut to `storage.loss_value_cut_bytes` (default `64`, from `64` to `4096`). Both apply to collections created **afterwards**: a collection's `K` and cut are fixed when it is created and replicated with its definition, like its join retention, so every member caps and cuts alike; the node refuses to start with a value outside its bounds. A loss beyond `K` records of one document may go unreported. `GET .../describe` of a `field` collection carries `conflicts: {retentionMs, recordsPerDocument, valueCutBytes}`, and `kimmy_loss_records_refused_total{reason}` (`cap`, `evicted`, `floor`, `horizon`, `oversize`, `invalid`) counts the records a member did not keep, as events on that member. See [Operations](docs/operations.md) and the deviations register.

**Added: a `conflictResolved` change-stream event, and `kimmy_conflicts_resolved_total{kind}`.** A member tells a client of each loss record that enters its own state, by a write it applies, a snapshot or Converge page, or a loss record sent to it, within the retention time of the lost write, as `{operationType: "conflictResolved", eventId, documentKey, path, kind, loser {stamp, value, truncated}, winner {stamp, value}}`. The winner is read when the event is delivered. It is **at least once over the members' streams and per member**: a consumer of one member's stream can miss a record that member never held; the same `eventId` (`cr1-` and a SHA-256, the same on every member) can come from each member, and again from one member after a rewind, so deduplicate on it; the rewind reports nothing. A record kept beside a live register is told too. The counter counts the events a member has made, per kind (`retiredWriter` is reserved and stays 0), when the transaction that stores them commits. See [Change streams](docs/change-streams.md#conflictresolved).

**Added: a webhook can be subscribed to `conflictResolved`.** A subscription that lists `conflictResolved` in `operations` is sent the lost writes of a `field` collection as events, in the change-stream shape without the resume token and with `database` and `collection`. It is opt-in: an absent or empty `operations` is still the four document operations, and registering it on a `document` collection is refused with `400` naming `mergePolicy`. The node that delivers a subscription sends every loss entry it holds, its own and other members', so a record is not lost when it never held it itself, and one lost write can arrive up to once per member under one `eventId` (`cr1-…`, in the body and in `X-Kimmy-Event-Id`); deduplicate on it and never compare bodies, because `winner` is read when the event is sent. An event too large for `webhooks.max_payload_bytes` is sent with the winner's value left out (`"valueOmitted": true`).

### Fixed

- A write through an index into an array allocated whatever the index was, so `{"$set": {"arr.99999999": 1}}` over a short array could exhaust memory. A write whose index is more than 1500000 past the end of the array is now a `400` (`can't backfill more than 1500000 elements`) and changes nothing; a gap of exactly 1500000 is written. A run of digits too large to be an index (one that does not fit a 32-bit integer) is refused as a field that cannot be created in the array, and over a field that is absent the digits are still a key. See [Update operators](docs/query-language.md#update-operators).
- A path segment with a sign was read as an array index, so `{"$set": {"arr.+0": 1}}` wrote element 0. An index is now a non-empty run of ASCII digits (`00` and `01` are indexes): a segment such as `+0` is a field name, which cannot be created in an array (`$set` and `$inc` are a `400`, `cannot create field '+0' in element {arr: [ 7, 8 ]}`), `$unset` of it changes nothing, and a `$rename` source through it is refused as a source through an array by a name. A field name written into an array is refused with the same wording. The reading applies to reads as well: a filter, a projection or a sort through `arr.+0` finds no element, and `arr.00` and `arr.01` are positions 0 and 1. See [Update operators](docs/query-language.md#update-operators).
- An upsert took the fields it seeds from `$eq` only. It now also takes them from a `$in` or an `$all` of exactly one value, a `$or` of exactly one branch, and an `$and` of any of those; a `$in` of two values, a `$or` of two branches and a `$gte` with a `$lte` seed nothing, and two seeded paths that overlap (`{a: {$in: [5]}, "a.b": 1}`) are refused as the same path twice already was. See [Update operators](docs/query-language.md#update-operators).
- `$rename` of a source that goes through a scalar element or a scalar field of an element did nothing where it should be refused: `{"$rename": {"arr.0.x": "y"}}` over `arr: [1, 2]`, `items.0.sku.x` over a string `sku`, `items.0.x` over `items: [7]` and `grid.0.s` over an array of arrays answered success and changed nothing. The source is now walked through documents by key and arrays by index: a path that goes through a scalar, a `null`, or an array by a field name is a `400` (`cannot use the part (0 of arr.0.x) to traverse the element`, naming the part that holds the value) whether or not anything lies beyond it and whatever the destination is, a value that is there inside an array element is still the array-element `400`, and a key that is not there, an index past the end or a missing field is no change. See [Update operators](docs/query-language.md#update-operators).
- An upsert whose update was a pipeline seeded the document with the filter's fields in the order the filter wrote them, where an operator update sorted them, so `{zz: 1, aa: 2, k: 5}` with `[{$set: {z: 1}}]` stored `zz, aa, k, z`. The seed's top-level fields are now sorted by name after `_id` for every kind of update that runs over the filter's seed, in the one place the seed is built; a pipeline's own fields still follow in the order its stages write them, and a replacement upsert keeps none of the filter's fields but `_id`. See [Update operators](docs/query-language.md#update-operators).
- `$rename` of a source that is not there went through the array check first: `{"$rename": {"items.0.nope": "code"}}`, `items.5.sku` and `arr.5` over arrays answered `400` (`the source field cannot be an array element`) where the field being absent means there is nothing to move. A missing source is now a no-op whatever lies above it, and its destination is not looked at; a source that is there inside an element is still refused. See [Update operators](docs/query-language.md#update-operators).
- An upsert whose filter named one path twice or one path inside another (`{a: 1, "a.b": 2}`, `{a: {b: 1}, "a.c": 2}`, `{$and: [{a: 1}, {a: 2}]}`) seeded whichever value the key order let win. It is now a `400` (`cannot infer the fields an upsert seeds from the filter`) when nothing matches and an insert would be needed; two dotted keys beside each other (`{"a.b": 1, "a.c": 2}`) are still seeded. See [Update operators](docs/query-language.md#update-operators).
- An upsert seeded the nested documents of dotted filter keys in the order the filter wrote them, so `{"a.c": 1, "a.b": 2}` and `{"a.b": 2, "a.c": 1}` created different documents (`a: {c, b}` and `a: {b, c}`). The fields a dotted key creates are now sorted by name at every level, `_id` first and the fields the update adds after the filter's; a whole document given as the value of a filter key keeps its own order. See [Update operators](docs/query-language.md#update-operators).
- A replacement of a stored document whose body named a different `_id` was applied with the body's `_id` silently dropped, so `{filter: {_id: 1}, update: {_id: 2, v: 1}}` answered success and left `{_id: 1, v: 1}`. It is now a `400` (`_id is immutable and cannot be updated`) and the document is unchanged, as for an operator update that names `_id`. A body `_id` that is the stored one as a document id is applied, and one of another numeric type (`NumberLong(1)` over `1`) is stored as written; a body `_id` that is no document id (a double, `1.0` over `1`) is refused, so no document is stored under a key the store cannot read; a body with no `_id` keeps the stored one. A replacement upsert that inserts is refused on a different filter `_id` in the same way. See [`_id` is immutable](docs/query-language.md#_id-is-immutable).
- A replacement given as the update of an upsert ignored its own `_id`: `{filter: {k: 1}, update: {_id: 9, v: 2}, upsert: true}` inserted the document under a generated `_id` instead of `9`, and a filter `_id` that differed from the body's was not refused. The inserted document now takes the body's `_id` when the filter names none, and a filter `_id` and a body `_id` that differ are refused with a `400` naming the immutable field. The filter's other fields are still not carried into a replacement upsert, and the operator form keeps them. See [`_id` is immutable](docs/query-language.md#_id-is-immutable).
- `$rename` accepted a source or a destination inside an array element: `{"$rename": {"items.0.sku": "code"}}` moved the field out of the first element and `{"$rename": {"s": "arr.1"}}` wrote into the array, where `items.sku` renamed through the array without an index. A source or a destination that goes through an array is now a `400` (`the source field cannot be an array element`, `the destination field cannot be an array element`), as is a source through an array without an index or through a scalar (`cannot use the part (items of items.sku) to traverse the element`); renaming a whole array or a field of a sub-document is unchanged. See [Update operators](docs/query-language.md#update-operators).
- A numeric path segment addressed an array element only one level into an array: `{"$set": {"grid.0.1": 9}}` over `grid: [[1, 2], [3, 4]]` turned the inner array `[1, 2]` into the document `{"1": 9}`, and `$set`, `$inc` or `$push` below a scalar, a `null` or an array element replaced it with a document. A numeric segment now addresses an element of an array at any depth (`$set`, `$inc`, `$unset` and `$push` through `grid.0.1`, `d.0.0.1`, `items.0.tags.1`), and a write below a scalar, a `null` or an array element that is not a document is refused with a `400` (`cannot create field 'y' in element {a: 5}`) and changes nothing. A path and its other spelling in one update (`a.1` with `a.01`) is refused as a path conflict, as before. See [Update operators](docs/query-language.md#update-operators).
- A member that took a scoped definitions repair or a scoped restore of a collection logs the entry behind each index it restored as held state, and that entry's later delivery in a window never released the mark, so the member asked its peers for it again about every 5 minutes for as long as the entry stayed in its oplog, and until the origin wrote again advertised a servable position below it. The delivery now releases the mark and raises the servable position, and no ask is repeated.
- A member that held an entry as state and then took a window that reached its stamp without carrying it, because the sender had witnessed it as superseded, kept its held mark below the servable vector and asked its peers for the entry again every 300 s until retention collected it. After a window is applied, the member now drops the held mark of a document entry that its servable vector covers and that a newer version has superseded at its key. A covered mark whose entry is not superseded is still kept and asked for ([ADR-169](docs/decisions.md#adr-169--an-entry-held-as-state-is-released-when-it-arrives-in-a-contiguous-window)).

### Changed

- **Breaking: every write is stamped with an epoch, and a stamp and a resume token are longer** ([ADR-273](docs/decisions.md#adr-273--an-origin-is-a-node-and-an-epoch-and-a-stamp-carries-both)). A member mints an epoch (18 bytes) when it opens a store that holds none, and a restore and a rewind do not carry it, so a restored member's new writes cannot be taken as covered by what its peers recorded of its earlier ones, and what it lost comes back from them. A stamp is 44 bytes as a key (26 before) and 45 bytes as a token (a format byte `0x01`, then the key): the `stamp`, `stamps` and `etag` strings, and `if_stamp`, are 60 characters (35 before). A resume token on a three-member cluster is 284 characters (164 before). Old: a stamp or a resume token of 0.60 was accepted. New: it is `400` as malformed, and the message says the length and the first byte that were sent and what is accepted. A client that treats stamps and tokens as opaque strings changes nothing; one that keeps them across the upgrade must discard them, which the wipe does anyway.
- **Breaking: a resume token issued before a rewind may redeliver events after the member reopens.** A plain restart keeps the member's epoch, so a token it issued still resumes exactly. A rewind (`kimmyd restore --until`) clears the epoch, and a restore does not carry it: when the member is reopened it mints a new epoch, so it is no longer the member that issued the token, and the token resumes as on any other member, at-least-once. A change stream resumed with such a token may deliver again events it had already delivered. See [Change streams](docs/change-streams.md).
- **Breaking: a webhook event id carries the writer's epoch.** The body's `eventId` and the `X-Kimmy-Event-Id` header are `{hlc}-{node}-{epoch}`: the HLC as `<wall ms>.<counter>`, the node id as its hyphenated UUID, and the epoch as 36 lowercase hex digits, so the epoch is always the last 36 characters (`{hlc}-{node}` before). One node can stamp two changes at one HLC under two epochs (before and after a restore or a rewind), and they had one id, so a receiver that deduplicates on it, as [Webhooks](docs/webhooks.md) says to, dropped one of them. Old: `1794482424658.0-92182685-4a9c-4903-9123-223d2c353993`. New: `1794482424658.0-92182685-4a9c-4903-9123-223d2c353993-000001a1ca93180000005c1e9a07d2b4f836`. **A receiver that deduplicates on the id needs no change other than accepting the longer id** (89 characters for a 13-digit wall time and a one-digit counter, 52 before); one that parses the id must take the epoch off the end. Ids it stored from 0.60 never match a 0.61 id, which the wipe makes moot.
- **Breaking: the storage engine is redb 4.5 where it was 4.4, which is a storage boundary.** The file format is unchanged (still 3), redb 4.5 reads a 4.4 file, and its default mode still locks the whole file, but a build refuses a store whose recorded redb major.minor is not its own, so this release does not open a store a build on redb 4.4 wrote: the wipe above covers it, and no further step is needed. Nothing of the new multi-process modes is used. redb 4.5 also fixes the cache reading that could panic a `/metrics` scrape in a debug build during writes (`storage-cache-metrics`), so the build no longer turns overflow checks off for redb in debug and test builds.
- **A webhook progress entry the reader cannot use is now logged.** An entry of `__webhook_progress` whose key is not an origin (the bare node id written before 0.61.0, or malformed text), or whose value is not a 10-byte HLC, counts as nothing delivered, as before: the events it covered are sent again (at-least-once). The node now logs it at `WARN` once per process for each subscription and key (`a webhook progress entry cannot be read`, naming the subscription, the record, the key and what is wrong), and at `DEBUG` after that. No metric counts it.

### Security

- **`rmcp` is updated to 3.9.0 for RUSTSEC-2026-0462** (the affected client code is not built into kimmyd). The advisory is unbounded response-body buffering in the Streamable HTTP client. The MCP server builds only the server half of `rmcp` (`server` and `transport-streamable-http-server`), so that client is not compiled in and no request of ours can reach it.

## 0.60.0 - 2026-11-03

**Read before upgrading: 0.60.0 opens a store and a backup 0.59.0 wrote, with no wipe. Stop every member and start them all on 0.60.0.** Nothing stored changes (the storage schema is still 7 and the cluster protocol still 2), but what the query layer holds and answers does, and some requests that ran can now be refused; the **Breaking** lines below are the list. Read these first: an `update`, `delete` or `find_and_modify` over an index range, a `find` with a filter that rejects most of a very large inexact range, and a filtered vector search are held to `aggregate.memory_limit_bytes` and the node's pool (`413`, or `503` when the pool is full); a `$sort` with no `$limit` after it charges its sort keys, so a large one can be refused sooner; a memory refusal of an aggregation names the state it holds (`the buckets of $group`, `the heap of $sort`) and not the input; `{$limit: 0}` and a pipeline of more than 1,000 stages are `400`. An aggregation that begins with `$count`, `$group`, `$bucket`, `$sortByCount`, `$sample`, a `$sort` with a `$limit`, or a stage that streams is answered over a collection above the per-request limit, and an error in a document past a full `$limit` is no longer raised.

### Added

- The trigonometric expression operators `$sin`, `$cos`, `$tan`, `$asin`, `$acos`, `$atan`, `$atan2`, `$sinh`, `$cosh`, `$tanh`, `$asinh`, `$acosh`, `$atanh`, `$degreesToRadians` and `$radiansToDegrees`, and `$log` with a base (`{$log: [number, base]}`), as the reference answers them: a double for an integer or a double, a `Decimal128` for a decimal (computed to 34 digits, the same bytes on every member), `null` for a null or missing operand, `400` for a value that is not a number or is outside the domain, in the reference's words. The decimal results are the nearest 34-digit value; the reference's library is within a unit of the last place of it, so a decimal answer can differ in the last digit or two. A decimal `$log` is `ln(x) / ln(base)` rounded once, agreeing with the double form; **the reference differs** for a base other than 2 and 10 (it divides `ln(x)` by the base: `{$log: [Decimal128("2"), Decimal128("3")]}` is `0.2310…` there and `0.6309…` here), see the register. See [Trigonometry and logarithms](docs/aggregation.md#trigonometry-and-logarithms) and the [register](docs/deviations.md).
- `$sum`, `$avg`, `$min` and `$max` as expression operators, over an array, a list of operands or one value (`{$sum: "$prices"}`, `{$max: ["$a", "$b"]}`): the widths and the decimal rule of the `$group` accumulators, which run the same code, and the reference's answers for 387 of 392 recorded calls, the other five in the register (a `$min` or `$max` of equal values keeps the first, where a `$group` keeps the last: see Changed). See [Totals and extremes](docs/aggregation.md#totals-and-extremes).
- `$binarySize` (a string's UTF-8 bytes or binary data's length), `$bsonSize` (a document's size encoded as BSON), `$tsSecond` and `$tsIncrement` (the halves of a timestamp, each a long). See [Sizes and timestamps](docs/aggregation.md#sizes-and-timestamps).
- `$rand`, a double in `[0, 1)` drawn afresh each time it is evaluated, and `$sampleRate`, a filter clause (`{$match: {$sampleRate: 0.33}}`, also `find`, `update`, `delete` and `count`) that matches a document when a draw is below its rate. A `$rand` in a pipeline-style update is drawn once on the member that accepts the write and stored, and the document that results is what replicates. There is no seed. See [Random numbers and `$sampleRate`](docs/aggregation.md#random-numbers-and-samplerate).

### Fixed

- **An `update`, `delete` or `find_and_modify` whose filter uses an index now ends at the request deadline and at the node's stop while it gathers its candidates.** It gathered the document key of every entry of the index range under the single writer, and nothing looked at the clock or the stop until the first candidate document was read after the whole range was gathered, so a range of twenty million entries ran past `server.request_timeout_secs` and past the shutdown. It is now `503 timeout` (or `503 node_stopping`) with nothing written, as a scan of the collection was ([ADR-270](docs/decisions.md#adr-270--an-aggregations-stages-run-as-a-chain-of-sinks-and-the-stages-that-do-not-block-stream), second addendum). After a first commit a `multi` write is still not cut by its deadline (ADR-192); the node's stop ends it as `500 partially_applied`, cause `stopping`, with what landed.
- **0.59.0's notes said a `$sample` `size` over the document limit is a `400`. It is not.** `$sample` has no cap of its own: the reservoir holds documents the pipeline already holds, and a `size` over the input, however large, answers the whole input in a random order, as the reference does ([ADR-263](docs/decisions.md#adr-263--the-sortbycount-replacewith-unset-sample-redact-and-unionwith-stages)). Nothing in the build changes; the 0.59.0 section below is left as it was released.

### Changed

- **Breaking: an `update`, `delete` or `find_and_modify` whose filter uses an index can now be refused `413` when the keys and documents it holds under the writer pass the per-request limit, and one that gathers more than 10,000 keys can be refused `503` at once when aggregations have filled the pool** ([ADR-270](docs/decisions.md#adr-270--an-aggregations-stages-run-as-a-chain-of-sinks-and-the-stages-that-do-not-block-stream), second addendum; the memory is ADR-269's). Such a write finds its candidates inside the write transaction: it gathers the document key of every entry of the index range under the node's single writer before it reads a document, and a `multi` write gathers the whole range again for each of its chunks. The commonest is a claim (`{status: "pending"}`, even with `multi: false`), which gathers every pending key to find the first match.
  - Old: answered however large the range, holding every key uncharged, and running past the request deadline and the node's stop while it gathered them.
  - New, past the limit: `413 answer_too_large`, ``what the write holds is 107374244 bytes, over the limit of 107374182 bytes one write may hold at once (aggregate.memory_limit_bytes); narrow the filter on the indexed field so that its range is smaller, which can be done in several writes, each over part of the range; or raise aggregate.memory_limit_bytes``. Nothing was written. A key is charged at about 82 bytes (100 for an `_id` of up to 40 bytes), and the documents the write matches (a chunk's, or the up to 10,000 a `find_and_modify` that sorts holds) are charged with them: 1,309,441 keys on a 2 GiB member (5,237,764 on 8 GiB, 10,475,529 on 16 GiB).
  - New, when the pool is full and the write gathers past its first 10,000 keys: `503 timeout` (`retry: wait`), ``what the write holds needed 820082 more bytes of the node's pool of aggregation memory (aggregate.memory_pool_bytes, 214748364 bytes, 214748330 reserved now by all requests, this one's included); retry later, or hold less: narrow the filter on the indexed field so that its range is smaller``. **At once**: a write holds the node's single writer and does not wait for the pool as a `find` or an aggregation does, so a request that is the older holder is refused too. Nothing was written.
  - A `multi` write whose range or documents grow past the limit between chunks is `500 partially_applied` (`retry: verify`), with the `413` as `cause`, as any failure after a first commit is (ADR-192). The pool is not asked for again between chunks unless a chunk's keys and matched documents together come to more than the most an earlier chunk held (more keys in the range, or heavier documents); a later chunk of heavier documents can be refused on a full pool, and the answer is then `partially_applied` with the counts.
  - The first 10,000 keys of a gather are not charged, so an ordinary indexed write never asks the pool; a write that no index serves, or that names `_id`, is unchanged. A `find_and_modify` with `upsert` over a range that passes the limit is refused too, and nothing is inserted.
  - To keep what worked: narrow the filter on the indexed field so that its range is smaller, in several writes each over part of the range, or raise `aggregate.memory_limit_bytes` (and the pool with it). A claim over an exact key is gathered too: a queue of more than 1,309,441 pending documents on a 2 GiB member is refused until an exact range is streamed in the write transaction (ADR-270, second addendum, item 11(b)).
  - The metrics `kimmy_aggregate_memory_limit_refusals_total`, `kimmy_aggregate_memory_pool_refusals_total` and `kimmy_aggregate_memory_pool_used_bytes` count a write's refusals and bytes with the aggregations' and the `find`s' (their help text says so).
- **Breaking: a filtered `vector_search`, `hybrid_search` or `$vectorSearch` whose filter admits a very large number of documents can now be refused `413`, and one that admits more than 10,000 can be refused `503` when the pool is full** ([ADR-270](docs/decisions.md#adr-270--an-aggregations-stages-run-as-a-chain-of-sinks-and-the-stages-that-do-not-block-stream), second addendum). Old: the ids the filter admitted were kept in two collections with no bound, and the filter's range was read in pages whose keys and documents were held uncharged. New: the ids are charged to the aggregation memory pool under `aggregate.memory_limit_bytes`, and the filter is read once.
  - Old: answered `200` however many documents the filter admitted.
  - New, past the limit: `413 answer_too_large`, ``the documents the filter admits is 107374302 bytes, over the limit of 107374182 bytes one filtered vector search may hold at once (aggregate.memory_limit_bytes); narrow the filter so that it admits fewer documents, or raise aggregate.memory_limit_bytes``. About 126 bytes an id for an integer or ObjectId `_id` (162 for a string of 24 characters): 852,176 ids on a 2 GiB member (3,408,704 on 8 GiB, 6,817,408 on 16 GiB). A `$vectorSearch` stage draws on the memory budget of its pipeline, with no second limit.
  - New, when the pool is full and the filter admits more than 10,000: `503 timeout` (`retry: wait`), ``the documents the filter admits needed 1260126 more bytes of the node's pool of aggregation memory (aggregate.memory_pool_bytes, 214748364 bytes, 214748330 reserved now by all requests, this one's included); retry later, or hold less: narrow the filter so that it admits fewer documents``. A search that is the older holder waits for the pool up to its deadline, as an aggregation does.
  - To keep what worked: narrow the filter, or raise `aggregate.memory_limit_bytes` (and the pool with it). The first 10,000 admitted ids are not charged, so a selective filter never asks the pool.
  - The hits are the same as before, in the same order (score, then key): the filter is now read once, in the order its index finds cheapest, where a range whose filter rejected most candidates was read again for each page (twice over, in a measurement), and the pages of up to 10,000 documents and the key sets of the passes are no longer held. The same metrics count its refusals.
- **Breaking: a `find` that answers over a very large inexact index range, with a filter that rejects most of what the range holds, can now be refused `413`, and one that holds more than its window can be refused `503` when aggregations have filled the pool** ([ADR-270](docs/decisions.md#adr-270--an-aggregations-stages-run-as-a-chain-of-sinks-and-the-stages-that-do-not-block-stream), addendum; the memory is ADR-269's). A `find` whose filter uses an index for a range (`{t: {$gt: x}}` under an index on `t`, anything but one complete key or a union of them) and that is not sorted, or is sorted by `{_id: 1}`, returns its page in `_id` order, which the index does not give: it reads the range and keeps the smallest document keys of it, `skip + limit` of them at first, and when the rest of the filter rejects what it finds it goes back for twice as many, so a pass can hold a third to a half of the range. Those keys were held and charged to nothing: a range of 20 million entries holds about 0.8 GB in its largest pass, so three such requests together are more than a 2 GiB member has. They are now charged to a lease named `the index range of the filter` on the node's aggregation memory pool, under the same per-request limit (`aggregate.memory_limit_bytes`; a 2 GiB member: 107,374,182 bytes), at about 82 bytes a key (`held_set_key`, for an `_id` of up to 24 bytes; 100 up to 40), so **a pass of about 1.3 million keys (1,309,441 on a 2 GiB member, about 5.2 million on an 8 GiB one) is the most one `find` may hold**. **A pass that stays within the window is not charged**: at most `skip + limit` keys, and no more than the 10,000 a page may hold (with the one a smaller key replaces for a moment), as the page of documents is not. So `find {created: {$gte: x}} limit 20` over a range its filter accepts holds 21 keys, never asks the pool and is answered with the pool full; the first key past the window makes the lease and is charged with the ones before it. A `find` whose filter rejects every candidate is always answered over a range of up to about 2.6 million entries on a 2 GiB member, less its window, and always refused over about 3.9 million (between the two it depends on the window); a `skip + limit` of more than 1.3 million is refused at the first pass when the range holds that many entries past the cursor. The keys are given back when the `find` ends, however it ends. A `find` that takes any other path (an exact probe, an `_id` lookup, a scan of the collection, a range read in index order for a sort on anything but `{_id: 1}`) takes no lease, nor does `count`. A request the pool cannot cover is refused as an aggregation is: the youngest holder `503 timeout`, `retry: wait`, `Retry-After: 1`, and an older one waits up to the request deadline. The `find` and the aggregations share the pool, which bears on sizing `aggregate.memory_pool_bytes`.
  - Old: answered `200` however large the range, holding its keys uncharged.
  - New, past the limit: `413 answer_too_large`, ``the index range of the filter is 107374244 bytes, over the limit of 107374182 bytes one find may hold at once (aggregate.memory_limit_bytes); narrow the filter on the indexed field so that its range is smaller; sort by anything but {_id: 1} ({_id: -1} included) when skip + limit is at most 10000, which reads the range in index order and holds only the page; use a smaller skip, paging with `cursor`; or raise aggregate.memory_limit_bytes``.
  - New, when the pool is full and the `find` is past its window and the youngest holder: `503 timeout` (`retry: wait`), ``the index range of the filter needed 8364 more bytes of the node's pool of aggregation memory (aggregate.memory_pool_bytes, 214748364 bytes, 214748330 reserved now by all requests, this one's included); retry later, or hold less: narrow the filter on the indexed field, sort by anything but {_id: 1} when skip + limit is at most 10000, or use a smaller skip``. (A `find` within its window is not charged and has no such `503`.)
  - To keep what worked: narrow the filter on the indexed field, sort by anything but `{_id: 1}` (`{_id: -1}` included; a sorted `find` is refused `400` past a `skip + limit` of 10,000), use a smaller `skip` and page with `cursor`, or raise `aggregate.memory_limit_bytes` (and the pool with it). Sorting by `{_id: 1}` and paging does not help, as the first page is the one that reads the range. A paged walk that holds no keys, which removes these refusals, is planned (ADR-270, "For later"); until then a `find` over a large inexact range reads the whole range and holds its keys under the pool.
  - The metrics `kimmy_aggregate_memory_limit_refusals_total`, `kimmy_aggregate_memory_pool_refusals_total` and `kimmy_aggregate_memory_pool_used_bytes` count a `find`'s refusals and keys with the aggregations' (their help text says so), and the aggregations' refusals keep their text.
- **`$count`, `$group`, `$bucket`, `$sortByCount`, `$sample` and a `$sort` followed by a `$limit` no longer hold their input, and a collection above the per-request limit is answered by them** ([ADR-270](docs/decisions.md#adr-270--an-aggregations-stages-run-as-a-chain-of-sinks-and-the-stages-that-do-not-block-stream)). Each takes its documents as the source reads them and keeps its state: a counter for `$count`; the buckets, and the values each accumulator keeps, for `$group`, `$bucket` and `$sortByCount`; the first `skip + limit` documents for a `$sort` with a `$limit` (and an optional `$skip` between them), which are the first of the stable sort, ties in arrival order, so the answer is the one a sort and a take gave; the sample for `$sample`, drawn from the same source of positions as before. `[{$count: "n"}]`, `[{$sort: {t: -1}}, {$limit: 10}]`, `[{$group: {_id: "$k", n: {$sum: 1}}}]` and `[{$sample: {size: 5}}]` over a collection above `aggregate.memory_limit_bytes` answered `413 answer_too_large` (`the source read`) and, above 100,000 documents, `400 the source collection admits more than 100000 documents, the pipeline limit`; they are answered, in the memory of their state. The state is charged as it grows and given back when the stage finishes. The 100,000-document ceiling stays on what the state holds: the number of groups or buckets of a `$group`, `$bucket` or `$sortByCount`, the `skip + limit` documents of the heap, and the documents of a sample (`$group produced 100001 documents, over the pipeline limit of 100000` for a `$group` over keys that never repeat, which no streaming helps); a `$count` has none. A `$sort` that is not followed at once by a `$limit` (`$sort`, then a `$match`, then a `$limit`) and `$bucketAuto` still hold their input. An error in a later document reaches the pipeline before one in a stage after it, as in the entry above.
- **Breaking: a memory refusal by one of those stages names the state, not the input.** The status (`413`, or `503` from the node's pool) and the code are unchanged; a client that matches the holder in the message sees, for documents the stage takes one at a time (from the source, or from a stage that streams): `$group`, `the input of $group` (streamed) or `the source read` (read whole) becomes `the buckets of $group`; `$bucket`, `the input of $bucket` becomes `the buckets of $bucket`; `$sortByCount`, `the input of $sortByCount` becomes `the buckets of $sortByCount`; `$sort` with a `$limit`, `the input of $sort` becomes `the heap of $sort`; `$sample`, `the input of $sample` becomes `the reservoir of $sample`; `$count`, `the input of $count` is refused no more for documents that arrive one at a time, since a counter holds nothing. A `Vec` that is handed to the stage whole (the output of a stage that blocks, the copy a `$facet` branch is given, the documents of a `$lookup` or `$unionWith` sub-pipeline, the `$vectorSearch` hits) is charged on arrival and given back as each document is taken, and a refusal while it drains still names `the input of $count` (or `$group`, `$sort`, `$sample`). A pipeline that begins with one of these stages is no longer refused at `the source read` or with `400 the source collection admits more than 100000 documents, the pipeline limit`. `the buckets of $group (with its input, still held)`, which a stage run over a whole input named, is `the buckets of $group` when the stage is run by the chain; a `$facet` branch and a sub-pipeline run through it too.
- **Breaking: a `$sort` followed by a `$limit` charges the sort keys of the documents it keeps, which the `$sort` it replaces held without charging.** The heap charges each document it keeps together with its keys (the value of each key and its slot), so a heap that keeps nearly all of its input is refused up to the size of its keys earlier than the `$sort` was, when something after it shrinks the answer. `[{$sort: {s: 1}}, {$project: {_id: 1}}, {$limit: 100000}]` over 60,000 documents of a 1,000-character `s` (69 MB charged) on a 107 MB budget answered 60,000 `_id` documents, and is `413 answer_too_large` (`the heap of $sort is N bytes, over the limit of 107374182 bytes one aggregation may hold at once`) at about the 48,000th. When the whole answer is returned the answer's own charge was already larger, and when the `$limit` is well under the input the heap holds far less than the `$sort` did. The `$sort` with no `$limit` after it charges its sort keys as well, in the next entry.
- **Breaking: a `$sort` with no `$limit` after it charges its sort keys, which it held without charging, so a large one can be refused sooner.** The sort reads the keys of each document once and holds them, with the documents, until it has merged its runs; they were held beside the input and charged to nothing, which the heap of a `$sort` followed by a `$limit` has charged since the entry above. They are now charged as they are read, at the same price (the vector of a document's keys and each key's value, in its slot), to a lease named `the sort keys of $sort (with its input, still held)` and given back when the stage ends. The status (`413 answer_too_large`, or `503` from the node's pool) and the order of the answer are unchanged. `[{$sort: {pad: -1, _id: 1}}]` over 20 documents of an `_id`, a `g` and a 400-character `pad` (25,000 bytes charged as the input) now needs 39,880 bytes, 14,880 of them keys, and is refused `the sort keys of $sort` at 39,879; a key that is a number or a short string adds little more than its slot. A `$sort` over documents that are most of the budget and are sorted by a long string can now be refused where it answered, and a `$sort` that keeps all of its input and one that is followed by a `$limit` of all of it now hold the same bytes. To keep what worked: sort by a shorter key, add a `$limit`, or raise `aggregate.memory_limit_bytes`.
- **The memory-limit test of Z1 moved with `$count`.** `[{$addFields: {big: <8 MiB>}}, {$count: "n"}]` over 1,000 documents was `413 answer_too_large` at about 429 MB (`the input of $count`) because `$count` collected what it was given. `$count` holds a counter, so that pipeline is now answered in constant memory, and the guard against one request ending a member is aimed at a pipeline that has to hold the memory: `$addFields`, then `$group` with a `$push` of the big field (or a `$sort` with no `$limit`), refused `413` within a document or so of the limit, naming `the buckets of $group` (or `the input of $sort`). That is not a weaker guard: it refuses a request that holds the same memory at the same size, and a test shows that the `$count` pipeline it was aimed at is answered under a limit of 64 KiB.
- **An error in a document past a full `$limit` is no longer raised, and a pipeline that fails may fail with a different error** ([ADR-270](docs/decisions.md#adr-270--an-aggregations-stages-run-as-a-chain-of-sinks-and-the-stages-that-do-not-block-stream)). The stages `$match` (after the first), `$project`, `$addFields`/`$set`, `$replaceRoot`/`$replaceWith`, `$unset`, `$redact`, `$unwind`, `$skip` and `$limit` now take one document at a time through the whole run of them, and a `$limit` that is full ends the read of the source, as in the reference. `[{$addFields: {x: {$divide: [1, "$d"]}}}, {$limit: 5}]` over 100,000 documents of which the 7th has `d: 0` answered `400` (`$divide` by zero) because `$addFields` ran over every document first; it now answers the first five. A `$limit` also ends an `$unwind` in the middle of an array, so an element past it that would fail is not made. The same order changes which error a failing pipeline reports when two stages can fail: the old loop ran each stage over every document and reported the first stage that failed, the pipeline now reports the first document that fails. `[{$addFields: {c: {$add: ["$a", 1]}}}, {$addFields: {q: {$divide: ["$a", "$b"]}}}]` over `{a: 1, b: "x"}` and then `{a: "s"}` answered `400 $add needs numbers, found a string` (the first stage, which fails on the second document) and now answers `400 $divide needs numbers, found a string` (the first document, which fails in the second stage). A pipeline that answered still answers the same documents in the same order, and a failure that no `$limit` hides is still a `400` with the message it had, except where the entries below refuse what answered: the keys of an index range are now charged to the budget, a pipeline over 1,000 stages and a `$limit` of 0 are refused. A stage that blocks (`$sort` with no `$limit` after it, `$bucketAuto`, `$setWindowFields`, `$densify`, `$fill`, `$facet`, `$lookup`, `$graphLookup`, `$unionWith`) still takes all of its input before it answers; `$count`, `$group`, `$bucket`, `$sortByCount`, `$sample` and a `$sort` with a `$limit` after it take theirs as it comes and keep a state (below).
- **A stage that streams, wherever it is, no longer has the 100,000-document ceiling on what it hands on; the memory budget and the request deadline bound it.** `[{$project: {a: 1}}, {$limit: 5}]` and `[{$addFields: {x: 1}}, {$match: {x: 1}}]` over a collection of 150,000 documents answered `400 the source collection admits more than 100000 documents, the pipeline limit. Narrow it with a more selective $match` (`the leading $match admits more than 100000 documents` for a pipeline with a leading `$match`); the source is now read as the stages take it, and is not held. An inexact index range (`{t: {$gt: x}}` under an index on `t`) is the exception, in time and in memory: its documents are delivered in `_id` order, so the range is read whole to find them, and `[{$match: {t: {$gt: x}}}, {$limit: 1}]` over a large range costs a walk of the range and can end at the request deadline (`503 timeout`); what it holds is the keys of the range, which a `$skip` and a `$limit` at the head of the pipeline bound to what they take and which are otherwise charged to the request's budget (below). The same holds after a stage that blocks and inside a `$facet` branch or a `$lookup` or `$unionWith` sub-pipeline: `[{$sort: {_id: 1}}, {$unwind: "$arr"}, {$match: {arr: 0}}]`, with the fan-out past 100,000 and the `$match` keeping a few, answered `400 invalid query: $unwind produced N documents, over the pipeline limit of 100000. Narrow the pipeline with an earlier $match` and now answers. The ceiling stays for what holds documents: a stage that blocks that is handed more than 100,000 documents by a stage before it, and the answer, are refused at the 100,001st in the words a stage that produced that many has always been refused in, `400 invalid query: $addFields produced 100001 documents, over the pipeline limit of 100000. Narrow the pipeline with an earlier $match` (it names the stage before; an `$unwind` that fans out past the limit is refused the same way, with the count at the limit plus one where it was the number built when the stage's check ran). A pipeline that begins with a stage that blocks, or has no stages, reads its source whole, and is refused over 100,000 documents as before.
- **Breaking: a memory refusal names the holder that is full, a stage that streams holds nothing of its own to be refused for, and the keys of an index range are charged.** A `413` (`aggregate.memory_limit_bytes`) or `503` (the node's pool) of a pipeline that begins with a stage that streams named `the source read`, and one of a stage that streams anywhere named `the output of $addFields (with its input, still held)` (`$project`, `$replaceRoot`, `$unwind` and `$redact` likewise); the text of the `503` begins with the same holder. It now names `the input of $sort` (or `$group`, `$bucket`, `$setWindowFields`, and so on) for a stage that blocks, which is charged document by document as they reach it and refused at the one that passes the limit, and `the output of the pipeline` for the answer (a refusal inside a `$facet` branch or a sub-pipeline names `the output of a $facet branch` or `the output of a sub-pipeline`, and not the answer of the request). A document that is handed to a run of stages that stream whole (the output of a stage that blocks, the copy a `$facet` branch is given, the documents of a sub-pipeline, the `$vectorSearch` hits) is charged as the input of the first of them, as it was, and given back as each document is taken. `[{$addFields: {c: "$pad"}}, {$match: {_id: 3}}]` over a collection many times the limit is answered where it was `413`, and so is `[{$sort: {_id: 1}}, {$addFields: {c: "$pad"}}, {$match: {_id: 3}}]` when the sorted documents fit, which was `413 the output of $addFields (with its input, still held)`. A fan of `$unwind` that keeps its input (a document and the elements still to come, for each level of `$unwind` of a descent) is charged too, as `the input of $unwind`: a descent of fifty `$unwind`s over fifty arrays of two elements of a megabyte document is refused at the budget (the loop was refused too, a stage's input and output doubling at each level, and named `the output of $unwind`), and one over arrays of a single element holds the document once, where the loop held it twice. **Breaking:** the keys of an inexact index range read in `_id` order, which a source collects without a count to bound them (a streamed source, and the source of a pipeline that begins with a stage that blocks), are now charged to the request's budget as `the index range of $match` and refused `413` past it, where they were held uncharged (about 80 bytes a key, so a range of 1.3 million entries on a 100 MiB budget). A `$skip` and `$limit` at the head of a streamed pipeline bound them to what they take: the memory is bounded by the budget and by that, the time by the request deadline, and the range is read whole either way. The limit, its figures and the `503` of the pool are otherwise unchanged. A pipeline that begins with a stage that blocks, or has none, still holds its source whole and is refused at `the source read`.
- **Breaking: a pipeline is held to 1,000 stages, with `400`** (`a pipeline has 1001 stages, over the limit of 1000 (a stage that expands, such as $count, counts as two). A $facet branch and a $lookup or $unionWith sub-pipeline are each counted on their own`; for an update pipeline, `invalid update: an update pipeline has 1001 stages, over the limit of 1000`). Any length was accepted: about 170,000 stages fit the 2 MiB body limit. The count is the reference's, measured: `$count`, `$sortByCount`, `$bucket`, `$setWindowFields` and `$densify` count as two (the reference counts what they expand to), so 999 `$skip`s and a `$count` are refused and 998 and a `$count` are accepted; every other stage measured counts as one, a trailing `$merge` or `$out` and each stage of a pipeline-style update included, and a stage not measured (a `$fill` with a method, the variants of `$densify`) counts as one (see [docs/deviations.md](docs/deviations.md#pipeline-stage-limit-adr-270)).
- **Breaking: `{$limit: 0}` is a `400`, as it is in the reference.** It was accepted and answered no documents; it is now refused, at the top level and in a `$facet` branch, a `$lookup` or a `$unionWith` sub-pipeline: `400 invalid query: $limit must be positive, found 0` (the reference's is "the limit must be positive"). A window of nothing is a `$skip` past the end or a `$match` that selects nothing.
- **A `$skip` and a `$limit` are moved ahead of the stages that neither filter nor change the number of documents, as the reference moves them, so an error in a document they drop is not raised** ([ADR-270](docs/decisions.md#adr-270--an-aggregations-stages-run-as-a-chain-of-sinks-and-the-stages-that-do-not-block-stream), closes [the deviation](docs/deviations.md#skipped-documents-adr-270)). `[{$addFields: {x: {$divide: [1, "$d"]}}}, {$skip: 5}, {$limit: 2}]` over documents of which the fourth has `d: 0` answered `400` (`$divide` by zero) and now answers the sixth and seventh documents, as the reference does (`$project`, `$unset`, `$addFields`/`$set`, `$replaceRoot`/`$replaceWith` and `$lookup` are the stages the window is moved ahead of; it stays behind `$match`, `$redact`, `$group`, `$sort`, `$unwind`, `$sample`, `$sortByCount`, `$setWindowFields`, `$graphLookup`, `$unionWith` and `$facet`, and an error that one of those raises, or that the window does not drop, is still raised). A run of `$skip` and `$limit` is one window first: two `$skip`s are one, two `$limit`s are the lesser, and `[{$limit: 8}, {$skip: 5}]` is `[{$skip: 5}, {$limit: 3}]`. A `$skip` of 0 is no stage, as the reference drops it, and so is an empty `$match: {}` after the first stage (a window is moved ahead of it unless it is one of the `$match` stages the pipeline begins with, which are the filter of the source), as the reference drops that too (`explain` of `[$addFields, $skip 0]`, `[$skip 0, $sort]`, `[$skip 0]`, `[$sort, $skip 0]` and `[$match {}, $sort]` shows neither stage; `q8-probes/reference-6.0.5/phaseB-q8d/20261102T1809Z/adr270-skip0.out`). Two consequences are visible: a `$skip: 0` between two `$match` stages at the head joins them into the filter of the source (`[{$match: A}, {$skip: 0}, {$match: B}]` plans `A` and `B` together against the indexes, with the same answer), and `[{$skip: 0}, {$sort: ..}]` begins with the `$sort`, so it reads its source whole with the 100,000-document ceiling (`400 the source collection admits more than 100000 documents`) where it streamed it. The stages `explain` lists are the stages that run, so it lists the window where it runs. A window that is moved to the head of a pipeline bounds the index range a streamed source reads to what it takes, and ends the scan, where it was behind a `$project`. The stage count of the 1,000-stage limit is of the pipeline as it is written.
- **`explain` of an aggregation says how each stage runs, describes the pipeline that runs, and says whether the source is read whole** ([ADR-270](docs/decisions.md#adr-270--an-aggregations-stages-run-as-a-chain-of-sinks-and-the-stages-that-do-not-block-stream), P3). `explain: true` listed the stages as blocking or in memory in words written apart from the executor, and did not say whether the source is held: a pipeline whose first stage streams or keeps a state reads its source with no ceiling of its own, and one whose first stage blocks reads it whole. Each entry of `stages` now has a `hold` (`streams`: passes one document at a time and holds one; `state`: holds its groups, a counter, a heap of `skip + limit` documents or a reservoir, and not its input; `blocks`: holds its whole input), derived from the chain the executor builds, so the two do not differ, and a `detail` that ends with the same words. **The existing JSON keys keep their names and meanings; these are new:** on a stage, `hold`, `state` (`counter`, `groups`, `heap`, `reservoir`), `heapDocuments` and `foldedInto` (the `$sort` that holds a `$skip` or `$limit` the heap stands for); on `source`, `streams`, `holds`, `sourceBound` (`skip + limit`, when a window is at the head), `indexRange` (an inexact index range is read whole in `_id` order and its keys are held, charged as `the index range of $match`). **`source.maxDocuments` is unchanged**: the pipeline's 100,000-document ceiling, reported for every filtered source. `source.streams` says what it holds: `false` when the first stage after the leading `$match` blocks (or there is none), the source is read whole as `the source read` and held to it, and over it a run is refused `400`; `true` when the source is read a document at a time with no ceiling of its own, the ceiling still holding what a stage that blocks keeps and the answer. The stages listed are the ones that run, as before (a `$skip` and `$limit` where the reordering put them). Where the `detail` text changed:
  - `$sort`: `sorts everything that reaches it in memory; blocking` becomes `sorts the documents that reach it by the keys; blocks: holds its whole input before it emits any output`, and, followed by a `$limit`, `...; holds a state, not its input: a heap of the first N documents of the sort, the $skip and $limit after it counted` (the `$skip` and `$limit` are `part of the heap of the $sort before it, which holds nothing else`).
  - `$group`: `groups everything that reaches it in memory; blocking, with one output per group` becomes ``groups the documents that reach it by the `_id` expression, with one output per group; holds a state, not its input: its groups, one for each distinct key``. `$count`: `counts everything that reaches it and emits one document; blocking` becomes `counts the documents that reach it and emits one document; holds a state, not its input: a counter`. `$sortByCount` likewise, and `$bucket` with `its buckets, one for each range a value falls in (and the default)`. `$sample`: `...; blocking, over the input the pipeline already holds (the pipeline's document limit applies to it)` becomes `...; the pipeline's document limit applies to what it keeps; holds a state, not its input: a reservoir of N documents, the size of the sample`.
  - `$bucketAuto`, `$setWindowFields`, `$densify` and a `$fill` with a method lost the `blocking, in memory: ` prefix; those four, and `$facet`, `$lookup` (both forms), `$graphLookup` and `$unionWith`, whose own text is unchanged, gain `; blocks: holds its whole input before it emits any output`. A `$fill` with no method said `fills a null or missing field from an expression, one document at a time`; it is run as a stage that blocks (it was never streamed) and now says `fills a null or missing field from an expression; blocks: ...`.
  - A stage that streams (`$match`, `$project`, `$addFields`, `$replaceRoot`, `$redact`, `$unwind`, `$skip`, `$limit`) gains `; streams: passes each document on as it arrives, holding one at a time`. A `$merge` or `$out` is `blocks`.
- **A refusal for the bytes held at the end of a `$facet` branch or a `$lookup` or `$unionWith` sub-pipeline names that, and no longer reads as the request's answer** ([ADR-270](docs/decisions.md#adr-270--an-aggregations-stages-run-as-a-chain-of-sinks-and-the-stages-that-do-not-block-stream), P3). The chain of a branch or a sub-pipeline ends in a collector that holds its output, as the request's does, and was named `the output of the pipeline` as the answer's collector is.
  - Old (0.59.0, which named the stage that held the bytes): `413 answer_too_large`, `the output of $addFields (with its input, still held) is N bytes, over the limit of M bytes one aggregation may hold at once ...` (or `the input of $sort ...`, `the buckets of $group (with its input, still held) ...`, and a `503 timeout` beginning with the same holder), from inside a `$facet` branch, a `$lookup` sub-pipeline or a `$unionWith` sub-pipeline. The unreleased entry above gave the end of such a chain the request's own name, `the output of the pipeline`; that is the text this replaces.
  - New: `the output of a $facet branch is N bytes, over the limit ...` for a `$facet` branch, `the output of a sub-pipeline is N bytes, over the limit ...` for a `$lookup` or `$unionWith` sub-pipeline. The status, the code and the retry class are unchanged. The request's own answer is still `the output of the pipeline` as the documents arrive and then `the answer`.
- **`$min` and `$max` in a `$group` (and `$bucket`, `$bucketAuto`) keep the last of values that compare equal, as the reference's do when its group runs straight over a collection or after a `$sort` (it keeps the first elsewhere: see the register); they kept the first.** With `{v: 1}` and then `{v: 1.0}` in a collection, `{$group: {_id: null, m: {$min: "$v"}}}` is now `1.0`, a double, where it was the int `1`; likewise `0.0` and `-0.0`, `1.0` and `1.00` as decimals, an int and a long, and a double `NaN` and a decimal one. The expression forms keep the first, in every form (recorded for a list of operands, an array and one value).
- **The sum of a lone `-0.0` is now `0.0` in a `$group`, `$bucket` and `$bucketAuto`**, as the reference answers; it was `-0.0`.

## 0.59.0 - 2026-11-02

**Read before upgrading: 0.59.0 opens a store and a backup 0.58.0 wrote, with no wipe. Stop every member and start them all on 0.59.0.** Nothing stored changes, but a good deal of what the query layer answers does, and some queries that ran are now refused; the **Breaking** lines below are the list. Read these first: integer results keep the reference's widths (`int` where there was `long`); an aggregation is held to a memory limit derived from the memory the member runs under (a 2 GiB container: about 100 MiB a request and 200 MiB for the node, `413` or `503` past them); `server.request_timeout_secs` (30 s by default) now ends a running query; `\d`, `\w`, `\s` and `\b` match ASCII only.

### Added

- The string, document and type expression operators ([ADR-260](docs/decisions.md#adr-260--the-string-document-and-type-expression-operators)): `$trim`, `$ltrim`, `$rtrim`, `$indexOfCP`, `$indexOfBytes`, `$regexMatch`, `$regexFind`, `$regexFindAll`, `$replaceOne`, `$replaceAll`, `$strcasecmp`, `$strLenBytes`, `$substrBytes`, `$mergeObjects` (also a `$group` accumulator), `$getField`, `$setField`, `$unsetField`, `$type` and `$isNumber`. The regex operators use the `$regex` filter's engine, so they carry its limits (no backreferences or lookaround).
- The date operators and named time zones ([ADR-261](docs/decisions.md#adr-261--the-date-operators-and-named-time-zones)): `$dateFromString`, `$dateFromParts`, `$dateToParts`, `$dateAdd`, `$dateSubtract`, `$dateDiff`, `$dateTrunc`, `$millisecond`, `$dayOfWeek`, `$dayOfYear`, `$week`, `$isoWeek`, `$isoWeekYear` and `$isoDayOfWeek`, and a `timezone` argument on every date operator, including `$year`, `$month`, `$dayOfMonth`, `$hour`, `$minute`, `$second` and `$dateToString` (which also gains `%j %w %u %U %V %G %z %Z` and `onNull`). A zone is an IANA name (the tz database 2026e is built in, nothing is read from the host, daylight saving included), a fixed offset such as `+05:30`, or `UTC`; names are matched in the database's case and `Z` is not a zone. A repeated local time (clocks going back) is its later occurrence, as the reference reads it. A date operator also reads a Timestamp or an ObjectId. The documented differences are in [docs/deviations.md](docs/deviations.md#date-operators-and-time-zones-adr-261). `$isoWeekYear` and `$dateDiff` answer a long, as the reference does; the other date parts answer an int.
- The `$group` (and `$bucket`, `$bucketAuto`) accumulators `$stdDevPop`, `$stdDevSamp`, `$top`, `$bottom`, `$topN`, `$bottomN`, `$firstN`, `$lastN`, `$maxN`, `$minN` and `$count` ([ADR-262](docs/decisions.md#adr-262--the-remaining-group-accumulators)). `$stdDev*` answers a double over the numeric values only; the `N` forms need a positive integer `n` of any size, refused for a group when its first document arrives (so over no input the answer is `[]`). `$top*` and `$bottom*` compare the whole value of each `sortBy` path as the reference does (an array element by element, an empty array below `null`), equal rows go to the first arrival, and `sortBy` may be empty. No `n` is refused for its size and the buffers are not counted against the pipeline document limit, as `$push` is not; they are charged to the request's memory budget ([ADR-269](docs/decisions.md#adr-269--one-memory-budget-for-an-aggregation-and-a-pool-for-the-node)). `$firstN`, `$lastN`, `$maxN`, `$minN`, `$stdDevPop` and `$stdDevSamp` also work as expressions over an array, such as `{$maxN: {n: 2, input: [1, 3, 2, null]}}`.
- The aggregation stages `$sortByCount`, `$replaceWith`, `$unset`, `$sample`, `$redact` and `$unionWith` ([ADR-263](docs/decisions.md#adr-263--the-sortbycount-replacewith-unset-sample-redact-and-unionwith-stages)). `$unionWith` appends another collection (through a sub-pipeline if given) after the input, needs `read` on it, and is refused when it reads what a `$merge`/`$out` of the pipeline writes; `$sample` is a bounded reservoir that answers in a random order (a `size` over the document limit is `400`, a `size` over the input is the whole input, a decimal `size` rounds half to even and `NaN` answers nothing); `$redact` makes `$$DESCEND`, `$$PRUNE` and `$$KEEP` real variables inside its expression only (`$$CLUSTER_TIME`, `$$USER_ROLES` and `$$SEARCH_META` stay refused); `$sortByCount` answers an int `count` (order of equal counts unspecified; first-seen here), `$sample` truncates a fractional `size` and answers nothing for `0`, `$unionWith`'s sub-pipeline accepts a `$facet`; `$cond` also takes its named `{if, then, else}` form. `$unionWith` charges bytes only for the documents it appends, never for what it scans, so a collection over 16 MiB that its sub-pipeline projects down is answered.
- Pipeline-style updates ([ADR-265](docs/decisions.md#adr-265--pipeline-style-updates)): an `update` that is an array of `$addFields`/`$set`, `$project`/`$unset` and `$replaceRoot`/`$replaceWith` stages computes the new document from the old one, on `update` (one or `multi`), `find_and_modify` (including `upsert`) and the MCP `update` tool. Any other stage, `arrayFilters`, or a result with another document's `_id` is `400`; an empty array changes nothing, a result without `_id` gets the stored one back, the same `_id` of another type is stored as written, and a `find_and_modify` upsert runs its pipeline on the seed only if it inserts; the result goes through the size caps, the validator, the index checks and the unchanged-document rule like any update.
- The `$setWindowFields`, `$densify` and `$fill` aggregation stages ([ADR-264](docs/decisions.md#adr-264--setwindowfields-densify-and-fill)), as the reference answers them. `$setWindowFields` computes a value per document from a `documents` or `range` window (dates with a `unit`; a numeric range bound takes in tied documents and `"current"` is the document itself) over partitions that leave in key order: the `$group` accumulators, `$covariancePop`, `$covarianceSamp`, `$rank`, `$denseRank`, `$documentNumber`, `$shift`, `$derivative`, `$integral`, `$expMovingAvg`, `$locf` and `$linearFill`. No window is rebuilt: every operator takes a document in and out of its state once, at O(1) or O(log n) a step. `$densify` generates documents for the gaps in a numeric or date field on a grid from the range start (months drift, as in the reference), passes through documents without the field, and counts what it would generate against the document limit before it makes any. `$fill` fills null and missing values from a `value`, `locf` or `linear`. The blocking stages hold what they buffer against the request's aggregation memory budget ([ADR-269](docs/decisions.md#adr-269--one-memory-budget-for-an-aggregation-and-a-pool-for-the-node)) and answer `413` past it, naming the stage.
- **Breaking: the HTTP JSON boundary reads Extended JSON regular expressions and timestamps as those types, where it stored nested documents.** It reads `{"$regularExpression": {"pattern": "ab+c", "options": "i"}}` and `{"$timestamp": {"t": 1, "i": 2}}` as a regular expression and a timestamp, where it kept them as nested documents. Both were already written that way, so a document read over HTTP and sent back stored its regex and its timestamp as plain documents. The regex-value form of `$regexMatch`, `$regexFind` and `$regexFindAll` (`regex: /ABC/i`) can now be sent, and `$type` of either answers `regex` or `timestamp`. Documents already stored are not touched. A client that read the nested shape back sees a regular expression or a timestamp.
- `explain` of an aggregation reports `memory` (`limitBytes`, `poolBytes`, `poolUsedBytes`), and the new settings `aggregate.memory_limit_bytes` and `aggregate.memory_pool_bytes` ([ADR-269](docs/decisions.md#adr-269--one-memory-budget-for-an-aggregation-and-a-pool-for-the-node)) set what it reports.

### Changed

- **Breaking: `server.request_timeout_secs` (30 s by default) now ends a running aggregation, a read scan and an update that has not yet written** ([ADR-266](docs/decisions.md#adr-266--the-request-deadline-ends-synchronous-work-at-its-next-check)). Synchronous work never yields, so the timeout could only abandon a request that was waiting; a reviewer's 135 s aggregation held a worker to its end and was answered `200`. An aggregation (every stage, including `$unionWith`, `$sample`, `$redact`, `$sortByCount`, `$setWindowFields`, `$densify` and `$fill`, `$map`, `$filter` and `$reduce`, `$lookup`, `$graphLookup`, the reads of other collections and the pipeline of a `$merge` or `$out`), the scan under `find`, `count` and `describe`, the exact vector scan and the keyword half of `hybrid_search`, and an update (a pipeline-style one included), delete or find-and-modify until its first commit now read the deadline about every 1 to 10 ms of work, whatever an iteration costs, and stop with the `503 timeout` the middleware gives, freeing the worker, over REST and `/mcp`. A request that commits more than once follows ADR-192: a `$merge`, `$out`, multi-document update or delete is cut only before its first commit (a `$merge` or `$out` creates no target when cut) and goes to its end after it. An index build, a bulk insert, a backup, a restore and a database drop are not cut. A query that legitimately needs more than the deadline needs the setting raised. The cadence follows time, not a count of iterations: every operator node of an expression ticks and charges what its arguments hold, nested values included, as do `$range`, regex scans and each accumulator step, so a request is late by at most one operation that cannot be interrupted (an expression that costs a quarter of a second an element is cut within about that, not after a thousand of them), never by the number of nodes in an expression or the size of its body. When the node stops, a request still running synchronous work ends at the drain deadline (`503 node_stopping`) instead of holding the storage engine open past it, so the stop closes the store cleanly. A `find_and_modify`, `update` or `delete` that has committed is never answered as a timeout. Supersedes the deferral in ADR-099.
- **Breaking: `\d`, `\w`, `\s`, `\b` and `\B` in a regular expression match ASCII only**, as the reference's do ([ADR-260](docs/decisions.md#adr-260--the-string-document-and-type-expression-operators), [Query language](docs/query-language.md#regex-compatibility)). `\d` is `[0-9]`, `\w` is `[0-9A-Za-z_]` and `\s` is the six ASCII white-space characters; before, they were the Unicode classes, so `\d` matched `٣`, `\w` matched `é` and `\s` matched U+00A0. The one engine behind them changes everywhere it runs, with two effects. (a) The `$regex` filter and the `$regexMatch`, `$regexFind` and `$regexFindAll` expression operators answer differently for non-ASCII text: `{"s": {"$regex": "^\\w+$"}}` no longer matches `"café"`, and `\b` finds no boundary beside an accented letter. (b) A collection validator's `pattern` and `patternProperties` (and the `$jsonSchema` filter's) read the same way, so the **new writes** an existing validator accepts change: `{"pattern": "^\\w+$"}` now refuses a write holding `é`, and `{"pattern": "^\\d{3}$"}` one holding Arabic-Indic digits; `{"pattern": "^\\S+$"}` now accepts a value holding U+00A0. The validator is not changed and stored documents are not re-checked, but `GET .../validator/violations`, which tests the stored documents when asked, now lists the ones a pattern rejects. Nothing stored depends on the classes (a partial index filter refuses `$regex`), so 0.59.0 needs no wipe. A pattern that needs the Unicode meaning writes `\p{L}`, `\p{Nd}` or `[\p{Alphabetic}\p{M}\p{Nd}\p{Pc}]`. The `u` flag is now accepted, and changes nothing.
- **Breaking: an expression refuses to build a string of 16 MiB or more (a string of 16,777,215 bytes passes, as in the reference) or an array or a document over 16 MiB of BSON**, with `413` (code `answer_too_large`) and a message that names what hit which limit, for example `the array $map builds is 20971520 bytes, over the 16 MiB array limit`. The length is worked out before the value is built: `$concat` (which had no limit), `$replaceOne`, `$replaceAll`, `$concatArrays`, `$map`, `$zip`, an array literal, `$split` and `$objectToArray`, and, for a document, an object literal, `$mergeObjects` (also the `$group` accumulator), `$setField`, `$arrayToObject` and the fields `$addFields`, `$set` and `$project` write ([ADR-267](docs/decisions.md#adr-267--the-documents-an-expression-builds-are-held-to-16-mib-an-accumulator-takes-one-expression-a-regex-as-a-fields-value-is-a-pattern)), so a `$reduce` that doubled a string, an array or a document (`{l: "$$value", r: "$$value"}` reached 5.3 GiB in 21 steps, and `$range: [0, 30]` ended a member) grew until memory ran out and now stops. `$regexFindAll` refuses an answer over 64 MiB the same way. The string limits are the reference's, and the message names a string's limit as 16777215 bytes. `$range` has no 100,000-element limit now: it is held to the 16 MiB array limit, worked out before it builds anything, so `{$range: [0, 200000]}` answers, as in the reference, and `[0, 2147483647]` is a `413`; the limit is 1,376,024 integers, where the reference's 100 MB is about 6.5 million. The arrays a `$group`, `$bucket` or `$bucketAuto` builds with `$push`, `$addToSet`, `$firstN`, `$lastN`, `$maxN`, `$minN`, `$topN` and `$bottomN`, and the `as` array of `$lookup` and `$graphLookup`, are held to the same 16 MiB, counted as they grow. A write path (`update`, `find_and_modify`) answers `413`, as an aggregate does, for a value an expression builds over its limit; it was `400`.
- **Breaking: a possessive quantifier (`a*+`, `a++`, `a?+`, `a{n,m}+`) in a regular expression is a `400`** in the `$regex` filter, `$regexMatch`, `$regexFind`, `$regexFindAll`, a `$jsonSchema` filter, and a validator set at creation or by `PUT .../validator`. The engine read it as a repetition of a repetition, which answered differently from the reference (`a*+a` matches `aa` here and nothing there). A validator already stored with one still loads and validates as before; replacing it applies the rule.
- **Breaking: a regular expression written as a field's value is a pattern, not a value to compare** ([ADR-267](docs/decisions.md#adr-267--the-documents-an-expression-builds-are-held-to-16-mib-an-accumulator-takes-one-expression-a-regex-as-a-fields-value-is-a-pattern)). `{"s": /ab/i}`, which over HTTP is `{"s": {"$regularExpression": {"pattern": "ab", "options": "i"}}}`, matches the strings that match the pattern, as `{"s": {"$regex": "ab", "$options": "i"}}` does, and an invalid or possessive pattern in it is a `400`. It answered `0` documents, with a `200`, for a valid pattern. `{"s": {"$eq": /ab/}}` still compares the regex as a value. A `partialFilterExpression` that holds a regex as a field's value is refused (a partial filter has no patterns; `$eq` is allowed); none can be stored, since a regex could not be sent as one before. A regular expression written as a field's value or given as `$regex` also matches a stored regular-expression value of the same pattern and flags, as the reference does; it matched strings only.
- **Breaking: every accumulator that takes one expression refuses an array literal of any length, with `400`** (`The $push accumulator is a unary operator`), as the reference does ([ADR-262](docs/decisions.md#adr-262--the-remaining-group-accumulators), [ADR-267](docs/decisions.md#adr-267--the-documents-an-expression-builds-are-held-to-16-mib-an-accumulator-takes-one-expression-a-regex-as-a-fields-value-is-a-pattern)): `$sum`, `$avg`, `$min`, `$max`, `$first`, `$last`, `$push`, `$addToSet`, `$stdDevPop`, `$stdDevSamp` and `$mergeObjects` in a `$group`, `$bucket` or `$bucketAuto`, for `[1, 2]`, `[1]` and `[]` alike. `{$sum: ["$a", "$b"]}` answered `0`, `{$avg: ["$a", "$b"]}` answered `null`, `{$min: [1, 2]}` answered `[1, 2]` and `{$push: ["$a", 0]}` pushed a list. Pass one expression, such as `{$sum: {$add: ["$a", "$b"]}}`, and push a list with `{$push: {$literal: [1, 2]}}` or `{$push: {$concatArrays: [["$a", "$b"]]}}`.
- **Breaking: the result types of integer expression results, and of `$sum` of integers, change to the reference's widths** ([ADR-268](docs/decisions.md#adr-268--integer-results-keep-the-references-width), [Aggregation](docs/aggregation.md#integer-result-widths)). Every integer an expression computed used to be an `Int64`; now `Int32` with `Int32` is an `Int32` (an `Int64` only when the final total does not fit: `[2147483647, 1, -1]` is an `Int32` in any order), an `Int64` operand gives an `Int64`, a long `$add` chain is summed exactly (`[LMAX, 1, -1]` is the long `LMAX`, it was a double), and a double stays a double, for `$add`, `$subtract`, `$multiply`, `$mod`, `$abs`, `$ceil`, `$floor`, `$round`, `$trunc` and `$pow` (`$pow` of `1` or `-1` to a negative power is a whole number; `$mod` of an integer by a whole-number double that fits `Int32` is an integer). `$size`, `$strLenCP`, `$strLenBytes`, `$indexOfArray`, `$indexOfCP`, `$indexOfBytes`, the elements of `$range` and `idx` of `$regexFind` and `$regexFindAll` are `Int32`. In `$group`, `$bucket` and `$bucketAuto`, `$sum` of integers is an `Int32` while every integer added was an `Int32` and the exact total fits one, and an `Int64` once an `Int64` was added or the total left `Int32` (so the sum of two longs is a long); `{$sum: 1}` and the `$count` stage count as `Int32`, and a group with nothing to sum is the `Int32` `0`; `$avg` is still a double. A `$setWindowFields` sum narrows to the narrowest width that holds its total, as the reference's window sum does. **Three results that were a double are now a `400`, as in the reference:** `$abs` of the smallest `Int64`, `$round` of an `Int64` rounded up past `Int64`, and a `$range` bound or step past `Int32`. A client that compared types, or read such a result into a 64-bit field by its BSON type, sees `int` where it saw `long` (`$type`, `$convert`, a typed driver); the numbers are the same, and a JSON body shows the same digits. A result that is stored (`$merge`, `$out`, a pipeline-style update) is stored in the new width, and a pipeline update whose only change would be a numeric width is a change while the same value and type is not. Nothing is rewritten: a stored value keeps its own type, and `$inc` and `$mul` already kept types as they do in the reference.
- **Breaking: `$toString` and `$convert` of a date before the year 0 or after the year 9999 are now an error** (`Could not convert date to string: date component was outside the supported range of 0-9999`), as the reference answers; 0.58.0 printed a negative or five-digit year.
- `$mod` takes a `Decimal128` (the exact remainder, a decimal); it was refused.
- **Breaking: a collection that `$lookup`, `$graphLookup` or `$unionWith` reads and that does not exist is read as empty on a node with no peers**, as the reference reads it; `$lookup` and `$graphLookup` answered `404` for it. On a node with peers it is still the `404` with the retry hint, because the collection may not have arrived from another member yet; `$unionWith` follows the same rule.
- **Breaking: a missing field path as the value of a field in `$addFields`/`$set`, a `$project` computed field or an object expression now leaves the field out** (and removes an existing field of that name), as the reference does; it stored `null`. A missing path inside an array is still `null`, and `$ifNull`, `$type` and the other operators read it as before.
- **Breaking: `$push` and `$addToSet` skip a field that is missing** ([ADR-264](docs/decisions.md#adr-264--setwindowfields-densify-and-fill)), in `$group`, `$bucket`, `$bucketAuto` and `$setWindowFields`, as the reference does. They appended `null` for it before. An explicit `null` is still a value: `$push: "$a"` over `{a: 1}`, `{}`, `{a: null}` is `[1, null]`, where it was `[1, null, null]`.
- **Breaking: a descending sort orders a document whose sort path reaches an array by the array's largest element** ([ADR-264](docs/decisions.md#adr-264--setwindowfields-densify-and-fill)), as the reference does, in `find`, `find_and_modify`, `$sort`, `$sortArray` and `$push`'s `$sort`. It used the smallest element in both directions: `[0, 5]` came after `3` descending and now comes before it. An ascending sort is unchanged.
- **Breaking: `$facet`'s 16 MiB answer limit, which answered `413` with the code `document_too_large`, now answers `answer_too_large`,** as do the other size caps of the expression and stage layer that are new in this release. The string, array and document an expression builds (16 MiB), `$regexFindAll`'s answer (64 MiB), `$facet`'s answer (16 MiB), `$unionWith`'s appended documents and the window stages' byte budget are refused with `answer_too_large` (retry `no`, never logged); `document_too_large` is kept for a client write that would store a document over 16 MiB. A client that branched on `document_too_large` for a `$facet` over its cap must branch on `answer_too_large` too; the status, the `retry` class and the message are unchanged. The client libraries name `answer_too_large` as of their next release.
- **Breaking: an aggregation that holds more than `aggregate.memory_limit_bytes` (derived from the memory the member runs under, as set out below) is refused with `413 answer_too_large`, and one the node's pool cannot cover with `503 timeout` (`retry: wait`, `Retry-After: 1`)** ([ADR-269](docs/decisions.md#adr-269--one-memory-budget-for-an-aggregation-and-a-pool-for-the-node)). A pipeline holds its documents whole, so a thousand documents each given an 8 MiB string by `$addFields` held 8 GB and ended the member. Everything a request holds is now charged to one budget as it grows, as an estimate of the bytes it takes parsed (a long string about its BSON size, a document of many small fields several times it: 400 integer fields count about 24 times their BSON, so a 2 GiB member reads about 1,160 such documents): the documents the source reads (the read stops at the one that passes the limit), each stage's input and output while it runs (so the peak of `$addFields` is input plus output), a `$group`'s buckets and what `$push`, `$addToSet`, `$firstN`, `$lastN`, `$top*`, `$bottom*`, `$maxN`, `$minN` and `$mergeObjects` keep, the foreign documents a `$lookup`, `$graphLookup` or `$unionWith` reads and the arrays it attaches, what `$setWindowFields`, `$densify` and `$fill` buffer (they share the request's limit), and the answer (the documents and their JSON). A new `aggregate.memory_pool_bytes` is shared by all aggregations on the node: a request reserves from it as its own total grows and returns it when it ends, however it ends, and the pool is granted oldest first (a request that finds it full waits for it up to its request deadline unless it is the youngest holder, which is refused, so equal requests ramping up together do not all fail). **The defaults are derived from the memory the member runs under, not fixed:** the pool is a tenth of the memory limit of the cgroup the process runs in (the tightest `memory.max` from its own cgroup, the path in `/proc/self/cgroup`, up to the root, so a systemd unit with `MemoryMax=` counts; else the v1 `memory.limit_in_bytes` the same way) or, with none, of the RAM, and a request may hold half the pool, since a request takes a little more than the parsed size it is charged (a 2 GiB container: a pool of about 200 MiB and about 100 MiB a request); an explicit setting wins, and the startup log says where each figure came from. **Pipelines whose held bytes pass the limit, which ran before, are now refused**: the source read is charged whole before any stage runs and only a leading `$match` narrows it, so `[{$count}]`, `[{$limit: 5}]`, `[{$sort}, {$limit}]` and `[{$group}]` over a collection above the per-request limit (about 102 MiB of BSON in a 2 GiB container) are refused, and `$addFields` over more than about half the limit is too, because it holds its input beside its output (the reference streams and spills; the streaming executor of 0.60.0 removes this). The message names what held the memory and says that a leading `$match` narrows what is read, that `$project`, `$limit` or `$match` after it reduce what later stages hold, or to raise the setting. New settings `aggregate.memory_limit_bytes` and `aggregate.memory_pool_bytes` (`KIMMY_AGGREGATE_MEMORY_LIMIT_BYTES`, `KIMMY_AGGREGATE_MEMORY_POOL_BYTES`), and series `kimmy_aggregate_memory_limit_refusals_total`, `kimmy_aggregate_memory_pool_refusals_total` and `kimmy_aggregate_memory_pool_used_bytes`.
- A `$group`, `$bucket`, `$bucketAuto` or `$sortByCount` output document is held to 16 MiB as a whole, `413 answer_too_large` naming the document: two `$push` accumulators of 15 MiB each, which were each within the bound, made a 30 MiB document ([ADR-269](docs/decisions.md#adr-269--one-memory-budget-for-an-aggregation-and-a-pool-for-the-node)).
- A `$fill`, `$setWindowFields`, `$lookup` or `$graphLookup` document is held to 16 MiB as a whole as well, `413 answer_too_large` (`the document the stage builds`), as `$addFields` already refused it: two 10 MB values added to one document answered 20,000,030 bytes before.
- **An aggregate answer counts against the pool until its last byte has been taken by the connection, and is written once.** The response body is handed to the server in 64 KiB slices of one buffer, with the pool's bytes held until the last is taken (a body yielded whole was taken at once, so a client that read nothing left a big answer uncounted), and the answer is serialised straight into the body, counted as it is written, where it was serialised twice, in chunks of 64 KiB allocated once at their size (the memory held beyond the charge while it builds is under one chunk, where a vector that doubles held up to as much again).

## 0.58.0 - 2026-10-31

**Read before upgrading: 0.58.0 does not carry a 0.57.0 store forward. Stop every member, wipe the data, start on empty directories and reseed.** Index keys are now derived under a different rule ([ADR-259](docs/decisions.md#adr-259--the-arrays-a-compound-index-spans-are-counted-by-their-place-in-the-path-and-0580-is-a-wipe-release)): a compound index counts the arrays its paths meet, so a path that fans out through an array of documents is an array. A store 0.57.0 wrote holds index entries for documents the new rule files unkeyed, and a later write to one would leave them behind. The storage schema is now 7: 0.58.0 refuses a 0.57.0 store and backup by name and writes nothing to them. There is no migration, and every member runs one release.

**Breaking:** a compound index counts the arrays its paths meet, not only the fields whose value is an array. `{x.a, c}` over `{x: [{a: 1}, {a: 2}], c: [1, 2]}` is `cannot index parallel arrays [c] [x]` (it was keyed before), and a one-element `x` counts; `{x.a, x.b}` over one array `x` is still allowed, and arrays nested on one path are not parallel to each other (`{x.a, c}` over `{x: [{a: [1, 2]}], c: 1}` is keyed). Two paths that meet inner arrays in different elements of one outer array are refused although MongoDB keys them ([docs/deviations.md](docs/deviations.md)). The same paths as ADR-258: a local write and a local `createIndex` are `400`, a replicated document is filed unkeyed and announced. The message names the arrays as MongoDB does, the later first.

**Added:** the `$merge` and `$out` aggregation stages ([ADR-255](docs/decisions.md#adr-255--the-merge-and-out-stages-and-the-sortarray-and-zip-operators)): the last stage of a pipeline writes its output instead of returning it, and the answer is `documents: []` with the counts under `merge` or `out`. `$merge` matches on `_id` only (`on` is absent or `"_id"`; another key is `400`, since two members could each insert), with `whenMatched` of `merge` (the default), `replace` or `keepExisting` and `whenNotMatched` of `insert` (the default) or `discard`; the `fail` modes, a pipeline-form `whenMatched` and `let` are `400`. `$out` writes into a collection that is new or empty, and has no `_id` already stored, as this member holds the target when the `$out` runs, and is `400` when the target holds any document (use `$merge`, or drop it first); across members the target can already hold documents, and an `_id` written elsewhere meets the output by last-writer-wins, as any two inserts of one `_id` do (ADR-006); the atomic replace of a populated collection is not offered. Writes go in chunks of `storage.multi_chunk_docs` and are not atomic: a failure leaves the earlier chunks written and answers `500 partially_applied` with the counts that landed. A pipeline that writes a collection it reads (its source or a `$lookup` or `$graphLookup` target) is `400`. The output's `_id` must be an ObjectId, string, integer, binary or finite decimal; every one is checked before the target is created or the first chunk is written, so a refused output writes and creates nothing. The caller needs `write` on the target, and `ddl` as well when the target is created. `explain` plans the stage and writes nothing.

**Breaking:** a write that an index on the accepting member cannot key (parallel arrays in a compound index, or more than 1,000 index keys for one document) is `400` ([ADR-258](docs/decisions.md#adr-258--a-write-an-index-cannot-key-is-refused-on-the-accepting-member-and-the-unkeyed-documents-are-reported)), as is a local `createIndex` over documents it cannot key (the message lists the first ten `_id`s and nothing is created); both answered `200` before. A document that arrives by replication, and an index definition that arrives by replication over existing documents, are still accepted and filed unkeyed. A `$merge` or `$out` output an index of the target cannot key is refused before the target is created and before the first chunk, with nothing written; a matched `$merge` document is checked by the write in its final form, which can follow earlier chunks. A document that is already unkeyed stays unwritable on this member until it is replaced with a keyable one.

**Added:** the `unkeyedDocument` change-stream event (`index`, `documentKey`, `reason` of `parallel_arrays` or `too_many_keys`), emitted on each member once per index per document when the member files it unkeyed, `GET /v1/db/{db}/coll/{coll}/indexes/{name}/unkeyed` to list them, and the counter `kimmy_index_unkeyed_refusals_total` ([ADR-258](docs/decisions.md#adr-258--a-write-an-index-cannot-key-is-refused-on-the-accepting-member-and-the-unkeyed-documents-are-reported)). `kimmy_index_unkeyed_total` no longer counts a local write, which is refused; it counts what a member files without being asked: replicated writes, the backfill of a replicated, restored or repaired definition, and a rewind. The refusals counter covers a unique index's refusal and a refused local `createIndex` as well. A `GET` of the unkeyed list with `limit=0` is `400`, as for the validator violations.

**Added:** the `$jsonSchema` filter operator ([ADR-257](docs/decisions.md#adr-257--the-jsonschema-filter-and-the-collection-validator)): `{"$jsonSchema": {...}}` matches the documents a draft-4 schema with `bsonType` accepts, in `find`, `count`, `$match`, update and delete filters, at the top of a filter or under `$and`, `$or`, `$nor` and `$elemMatch`; use it under `$nor` to find the bad records. A double in `multipleOf` is read to 15 significant digits and the remainder taken exactly, so `19.99` is a multiple of `0.01`; embedded documents in `enum` and `uniqueItems` compare in any field order; `type` beside `bsonType` on one level, a value listed twice in an `enum` and a type name listed twice are `400`. Every keyword it does not support (`$ref`, `$schema`, `default`, `definitions`, `format`, `id` and the rest) is `400` and named. It is never answered from an index, and a partial index filter refuses it.

**Added:** the collection validator ([ADR-257](docs/decisions.md#adr-257--the-jsonschema-filter-and-the-collection-validator), [docs/validation.md](docs/validation.md)): a collection carries `{"$jsonSchema": ...}` with `validationAction` (`error`, the default, or `warn`) and `validationLevel` (`strict`, the default, or `moderate`), set at creation or with `PUT` and `DELETE /v1/db/{db}/coll/{coll}/validator` (`ddl`), shown by `describe`, and replicated like a vector configuration. A write the validator refuses is `422` with the new error code `validation_failed`, naming the failing keyword path. It is enforced **on the member that accepts the write**: a replicated write, a snapshot, a repair and a restore are never refused, and a change of the validator does not recheck stored documents. A member that has not yet received the validator accepts a write the others would refuse, and the document it accepted is kept. `GET /v1/db/{db}/coll/{coll}/validator/violations` lists the stored documents that fail the current validator. New counters: `kimmy_validation_warnings_total`, `kimmy_validation_refusals_total`, `kimmy_validator_unparseable_total`. Client libraries that keep a list of error codes need `validation_failed`. A collection created with a validator is created with it in one commit and one `CreateCollection` entry. The validator's schema is stored with every type it was sent with (a binary, a `NaN`, an infinity, an `Int64`). A store 0.57.0 wrote opens with no wipe.

**Added:** the positional `$` ([ADR-256](docs/decisions.md#adr-256--the-positional--in-update-paths-and-find-projections)). In an update path, `items.$.shipped` addresses the first element of the array the filter matched on (the last array the filter touches in the order written, outermost for a nested path); `$` is `400` when the filter matched no array or a different one, with two `$` in a path or one after a `$[]`/`$[<id>]` segment, in `$rename`, and when an upsert inserts. In `find` and `findAndModify`, the projection `{"items.$": 1}` returns the document with the array cut to the first matched element; on `findAndModify` a refusal writes nothing, `returnDocument: "after"` is `400` when the update writes the array, a parent of it, or a descendant of it not reached through `$` (`items.0.qty`, `items.$[].qty`), or with an `upsert`, and a sorted `find` judges only the documents it returns. `$[]`, `$[<id>]` and `arrayFilters` are unchanged.

**Breaking:** `{"items.$": 1}` in a find projection is the positional projection; it was read as a field named `$`.

**Added:** the `$sortArray` and `$zip` expression operators ([ADR-255](docs/decisions.md#adr-255--the-merge-and-out-stages-and-the-sortarray-and-zip-operators)). `$sortArray` takes `{input, sortBy}` with `sortBy` of `1`, `-1` or a sort document, orders by the same total order as `$sort`, and is stable. `$zip` takes `{inputs, useLongestLength, defaults}`; `defaults` without `useLongestLength: true` is `400`, and the result is limited to 1,000,000 values. Before this both were refused as unknown operators.

## 0.57.0 - 2026-10-28

**Read before upgrading: 0.57.0 opens a store and a backup 0.56.0 wrote, with no wipe. Stop every member and start them all on 0.57.0.**

**Changed:** a replication round now fails after 10 s of silence from its peer on the reply to a pull that can take a partial window and on the reply to the divergence check, logged as `the reply to a pull timed out` and `the reply to the divergence check timed out` and counted in `kimmy_sync_failures_total`, where each waited the round's 30 s. A peer that answered the round's first request and then froze no longer holds the rest of the tick for half a minute (a lab with frozen members: no run at 30 s or more in 60, against 16 of 60). The bound is on silence, not on the frame, so a large window that keeps arriving is not cut short by it (the round's 30 s still applies). Replays and snapshot pages keep 30 s ([ADR-177](docs/decisions.md)).

**Security:** `h2` is updated from 0.4.15 to 0.4.20, which carries the fix for RUSTSEC-2026-0258 (low severity): the HTTP/2 stack the API listener runs on no longer accepts empty DATA frames without a limit.

## 0.56.0 - 2026-10-27

**Read before upgrading: 0.56.0 opens a store and a backup 0.55.0 wrote, with no wipe. Stop every member and start them all on 0.56.0.**

**Added:** the math operators `$abs`, `$ceil`, `$floor`, `$round`, `$trunc`, `$pow`, `$sqrt`, `$exp`, `$ln` and `$log10` in an expression, for `Int32`, `Int64`, double and `Decimal128` ([ADR-253](docs/decisions.md#adr-253--math-operators-now-and-remove-bit-the-bits-query-operators-and-pull-with-a-condition)). `$round` rounds half to even; `$round` and `$trunc` take a place from -20 to 100 (a negative place rounds to tens, hundreds, and so on); a decimal result is rounded once to 34 digits, and `$round` and `$trunc` of a decimal give exponent `-place`; an integer stays an integer while it fits `Int64`. `$sqrt` of a negative number, `$ln` and `$log10` of zero or less, `0` to a negative power and a negative base to a power that is not a whole number are `400`, never a `NaN`. A double's `$sqrt`, `$exp`, `$ln`, `$log10` and non-integer `$pow` come from the platform's math library, so their last digit can differ between architectures; a `Decimal128` result is the same bytes everywhere. `$$NOW` and `$$REMOVE` are system variables: `$$NOW` is one date for the whole request, read from the clock of the member that runs it, the same in every stage and sub-pipeline; `$$REMOVE` as the value of a field in `$project`, `$addFields` or a built document leaves the field out, and anywhere else reads as `null`. Before this the operators did not exist, and `$$NOW` and `$$REMOVE` were refused as unsupported system variables.

**Added:** `$bit` update operator (`{"$bit": {"flags": {"and": 6, "or": 1, "xor": 3}}}`, applied in the order written; the operand is an `Int32` or `Int64`, the field an integer or missing, read as `0` and created; two 32-bit integers give a 32-bit result, anything with a 64-bit value gives a 64-bit one; a double or decimal operand or field is a `400`). The filter operators `$bitsAllSet`, `$bitsAnySet`, `$bitsAllClear` and `$bitsAnyClear`, with an integer mask (a non-negative whole number in 63 bits) or an array of bit positions `0` to `63`, read the value as 64-bit two's complement; a value that is not a whole number never matches, a BinData mask is a `400`, they are never answered from an index and cannot appear in a partial index filter. `$pull` takes a condition: a document whose keys all start with `$` (`{"$pull": {"scores": {"$gte": 6}}}`, `{"$elemMatch": {"score": 8}}`) is tested against each element with the filter matcher and parsed once with the update; a plain document still removes only elements equal to it as a whole, so `{"$pull": {"results": {"score": 8}}}` leaves `{score: 8, item: "B"}`; a document mixing `$` keys and plain keys is a `400` that names `$elemMatch`. Every other `$pull` and every `$pullAll` is unchanged ([ADR-253](docs/decisions.md#adr-253--math-operators-now-and-remove-bit-the-bits-query-operators-and-pull-with-a-condition)).

**Breaking:** `$pull` of a value on a field that is not an array is `400` (`cannot apply $pull to non-array field "v"`), as `$pullAll` already was, where it was a silent no-op that reported the update as applied. A field that is missing is still a no-op. **Breaking:** a `$not` whose document has no operator in it (`{"r": {"$not": {"score": 8}}}`) is `400`, naming `$ne` and `$elemMatch`; it was read as the negation of an equality on a whole document and matched nearly every document.

**Added:** the `$facet` aggregation stage ([ADR-254](docs/decisions.md#adr-254--the-facet-bucket-bucketauto-and-graphlookup-stages)): several sub-pipelines over the same input, answered as one document holding each one's output under its name. A `$lookup` works inside a facet; `$$NOW` is one date across them. A `$facet` or a `$vectorSearch` inside a facet, no facets, more than 64, a name that is empty, starts with `$` or holds a `.`, and a facet that is not an array of stages are `400`. The facets' outputs together count against the pipeline's document limit, and the answer may not exceed the size of a stored document (16 MiB, `413`, naming the `$facet` answer and the remedy); the size is counted as each facet finishes and the request refused at the first document over it, so a later facet never runs for an answer that cannot be returned. Both are refused, never truncated.

**Added:** the `$bucket` and `$bucketAuto` aggregation stages ([ADR-254](docs/decisions.md#adr-254--the-facet-bucket-bucketauto-and-graphlookup-stages)). `$bucket` counts documents into the ranges `[b_i, b_i+1)` of `boundaries` (constants of one kind, strictly ascending; anything else is `400`) and answers only the ranges that received one, in boundary order; a value in no range is refused unless there is a `default` (below the first boundary or at or above the last), which takes every such value and is answered last. `$bucketAuto` sorts by the value and cuts it into at most `buckets` runs of about equal size, never splitting a value, as `{_id: {min, max}}`. Both take the `$group` accumulators as `output` (`count` by default; an output field named `_id` is `400`, since `_id` is the bucket's key). `$bucketAuto` `granularity` is refused.

**Added:** the `$graphLookup` aggregation stage ([ADR-254](docs/decisions.md#adr-254--the-facet-bucket-bucketauto-and-graphlookup-stages)): for each document, the documents of another collection reached by following `connectFromField` into `connectToField` from `startWith`, each once, attached as an array. **`maxDepth` is required** (0 to 1000) and is the only thing that ends a walk early; `depthField` records the step, `restrictSearchWithMatch` narrows the foreign side. The foreign collection is held whole and what the walks reach is held with the input, both against the pipeline's document limit and refused when over, never cut off. The collection named by `from` needs read access, as a `$lookup`'s does. The foreign read stops at the first document past the limit, with a message pointing at `restrictSearchWithMatch`.

**Fixed:** a `$lookup` in its pipeline form read the whole foreign collection before checking it against the pipeline's document limit; it now stops at the first document past the limit and the refusal points at the `localField`/`foreignField` form.

## 0.55.0 - 2026-10-26

**Read before upgrading: 0.55.0 opens a store and a backup 0.54.0 wrote, with no wipe. Stop every member and start them all on 0.55.0.**

**Breaking:** a resume token in the pre-0.30.0 single-stamp form is refused as malformed (`400`), as any string that is not a token a member issued is, where it was accepted and resumed from the entry alone. A client holding such a token resubscribes without one. Tokens a member issued (0.30.0 and later) are unchanged.

**Fixed:** a clustered node configured to bind HTTP on port 0 published `:0` to the topology, so clients were handed an address nothing listens on; it now publishes the port it bound. A double with no JSON number (`Infinity`, `-Infinity`, `NaN`) is spelled as canonical Extended JSON in responses (`inf` before), and a stored partial filter spells every NaN `NaN` whatever its sign bit (`-NaN` before; the definition compares the same either way). `docs/openapi.yaml` declares the node id as a UUID.

**Fixed:** a repair that pulls one collection's snapshot from a peer (the count half's scoped snapshot, for a collection this member lacks) walked every key written ahead of its cursor, so a collection receiving inserts at the tail of its key range faster than the pull committed pages kept it advancing without reaching the end. An advancing repair is never abandoned, so it held the peer's one repair slot and every other repair queued against that peer waited. The pull now ends at the last key the collection held when its first page was served; rows written after arrive by entries ([ADR-152](docs/decisions.md)).

## 0.54.0 - 2026-10-24

**Read before upgrading: 0.54.0 does not open a store or backup 0.53.0 wrote (redb 4.3 → 4.4). Stop every member, wipe the data, start on empty directories and reseed.**

**Breaking:** the store records the redb major.minor that wrote it in `kimmy.format` (and in the database's metadata), and a build refuses a store whose major.minor is not its own, in either direction, by name and before anything is written, with the same way out as the schema refusal. So 0.54.0 refuses a store 0.53.0 wrote, and no longer re-stamps an older record as its own. A store that records a schema and no redb version is refused as damaged.

**Breaking:** `Decimal128` arithmetic ([ADR-252](docs/decisions.md#adr-252--decimal128-arithmetic)). What answered `400` now answers. `$add`, `$subtract`, `$multiply` and `$divide` with a decimal operand give a `Decimal128`, rounded to 34 digits half to even at IEEE's preferred exponent (`1.10 + 1.20` is `2.30`): a sum or a quotient is exact and rounded once, and `$multiply` multiplies left to right and rounds each step, as MongoDB does, so a long chain is linear and the order matters where a step overflows or rounds; `$sum` and `$avg` over a group that holds a decimal are exact and give the same bytes in any document order, where they answered `400` (0.51.0 to 0.53.0) or skipped the decimal (before); `$inc` and `$mul` take a decimal operand and a stored decimal; `$toDecimal` and `$convert` to `decimal` (or `19`) convert, and a decimal converts to `double`, `int`, `long`, `string`, `bool` and `date`. An integer enters exactly and a double by its exact binary value rounded once to 34 digits (`0.1` is `0.1000000000000000055511151231257827`; send `{"$numberDecimal": "0.1"}` for one tenth), which differs from MongoDB's 15 digits. **`$inc` and `$mul` refuse a double operand on a stored decimal that is not exactly a decimal**, `400` naming `{"$numberDecimal": …}`; exact doubles (`0.5`, `2.0`), integers and decimals are applied. A zero divisor of any spelling is `400`, an overflow in `$inc` and `$mul` is `400`, an overflow elsewhere is `Infinity`, underflow is gradual, and every NaN result is the plain NaN. The update's cohort member is a write: `$inc: {n: Decimal128("0.00")}` on `1.5` stores `1.50` and counts in `modified`. `$mod` and date arithmetic with a decimal stay refused; `$round` and quantize are a later item. No schema, wire or stored-format change.

**Fixed:** a member left alone after a partition (it had declared every peer down) could wait for the replication loop's contacts to frozen peers before it re-announced itself. It announced to its member table only when discovery offered a seed, and discovery shares a loop with the sync tick, which waits out a handshake (10 s) and an exchange (10 s) on each peer that does not answer. The membership loop now announces on its own timer, at most once a second, while it holds no active member; a member with a peer does not.

**Fixed:** a member's offers of the peers discovery resolved to its membership waited for the replication loop's sync tick: a tick stuck on frozen peers held them back for as long as its dials took to time out. The task that resolves the seeds makes the offers itself now.

**Fixed:** a first start killed after the tables were created and before the schema was written left a store, with a sidecar at storage schema 0, that was refused on every later start as written by an older build (0.53.0 has the same flaw). The next start now finishes the first start; a schema-0 sidecar beside a store that records a schema is refused before anything is written when the store is clean; a dirty one is decided after redb's repair.

**Fixed:** a replication connection from a peer that died without closing it (a power loss, a cut cable) was served for the life of the process: its task, file descriptor and TLS session stayed, and there was no way to see it. Every cluster connection, dialled and accepted, now has TCP keepalive (first probe after 30 s idle, then every 10 s, three unanswered probes end it: about a minute), and the serving side ends a connection that has not completed TLS in 10 s, a frame that stops arriving for 30 s, or an answer the dialler stops reading for 30 s (`kimmy_sync_serve_failures_total{reason="timeout"}`), and one that sends no request for 300 s (`reason="idle"`, a new label, logged at INFO, so an alert on `timeout` does not fire for a dialler busy in a long index build). The 300 s is five times the writer's wedge bound and some 37 times the longest hold measured; a round that has been quiet 270 s after a long apply leaves its follow-up divergence check to the next round rather than send on a connection that may have been ended. A frame's body is also no longer allocated at the length the sender claims (up to 64 MiB) before the bytes arrive: room is made a megabyte at a time.

**Fixed:** a sync tick dialled its peers one after the other, so each peer that did not answer cost the dial bound (5 s) in front of every peer behind it, and three of them held the tick, discovery's join and the round's report for fifteen seconds; a write on a healthy member reached a member that was waiting on them late. The tick dials its peers together now and runs the rounds in order, one at a time as before. A connection held longer than the dial bound, or ended while it waited, is dialled again before its round. A peer that stops answering after its connection was made still costs the request timeout (30 s) in its round.

**Fixed:** a sync round against a peer that froze after its connection was made (the process stopped, or the host stalled) waited the request timeout, 30 s, for the answer to its first request, and the rounds of a tick are one after another, so every peer behind it waited too. The first request is answered from two small reads of the version tables, so its answer now has the handshake's 10 s; the rest of a round keeps 30 s. A failure is reported as `the first reply timed out`.

**Fixed:** an MCP tool call ran with no request deadline: a write that needed the storage writer waited for as long as the writer was held and the client saw a hang, a filtered vector search's keyed join had no deadline, and a request body that stopped arriving held the connection. MCP tool calls now get the same scopes as a REST request, with the same `server.request_timeout_secs`, and it covers the request body and the call together (a call gets what the body left; a body still arriving at the deadline is answered `503 timeout`, not rmcp's plain-text 500). A tool call that runs out of time is answered as a tool result with `isError: true` and `error: timeout`, `retry: wait` (the REST `503` envelope); storage work already running is not cut, as on REST. A `timeout` that used to reach an MCP client as a protocol error (a write that could not get the writer) is now that tool result.

**Fixed:** a REST write that came after a slow request body waited for the storage writer for the whole `server.request_timeout_secs` again, so a body that took 25 s of 30 s and a held writer answered `503 timeout` at about 55 s; the write-wait budget is now what is left of the request's deadline when the write begins, so the answer comes at the deadline. The same holds for a second write in one request. The `503` names the wait beside the deadline when they differ (`waited 5 s of the 30 s request deadline`).

The minimum supported Rust is 1.99.

## 0.53.0 - 2026-10-23

**Read before upgrading: 0.53.0 does not upgrade a data directory or join a cluster of 0.52 or older. Stop every member, wipe the data, start on empty directories and reseed.**

**Breaking:** binary `_id`s keep their subtype ([ADR-251](docs/decisions.md#adr-251--binary-_id-subtypes)), and 0.53.0 does not upgrade a store or join a cluster of 0.52 or older. (1) `BinData(0, X)` and `BinData(4, X)` are distinct documents: an insert that answered `duplicate_key` beside another subtype of the same bytes now succeeds, and a filter on `_id: BinData(4, X)` no longer finds `BinData(0, X)`. (2) Binary `_id`s order by length, then subtype, then bytes for `sort: {_id: 1}` and paging; `{_id: -1}`, `$sort` and the range operators already used this order, and 0.52 listed the binary `_id`s of one length by their bytes alone. (3) Every rendered binary `_id` carries its real subtype: change-stream and webhook `documentKey`, violation `documentKeys`, and vector hits. (4) Storage schema 6: 0.53.0 refuses, by name, a data directory or a backup written by 0.52 or older, and the schema 1 to 5 migrations are removed, so the upgrade wipes the data, and `/readyz` no longer reports the `phase` values `preflight`, `migrating`, `draining` and `refilling` (the OpenAPI enum drops them), and the series `kimmy_ddl_confirmations_total{outcome="unattributable"}` (and the OTLP instrument `kimmy.ddl.confirmations.unattributable`) is removed, since every member now names the change it refused; 0.52 refuses a 0.53 store. (5) Cluster protocol 2: 0.53.0 refuses a peer of an older release at the handshake, by name, so every member must run one release. **Upgrade:** stop every member, move each data directory aside and create an empty one, start every member on 0.53.0, and reseed ([operations.md](docs/operations.md#upgrades)). **Rollback:** stop every member, then start 0.52.x on the data directories moved aside at the upgrade, or wipe and reseed. The mixed-roll code is removed with the schema 1 to 5 migration: the frozen key form (keys now travel, are hashed in digests and are encoded in cursor tokens in the live encoding), the 0.50 vector chunk-id reads and adoption, and the `vector_chunk_ids` fact.

**Breaking:** a client write is now refused with `413 document_too_large` when the document it would store encodes to more than 16 MiB, and with `413 id_too_large` when it names an `_id` over 4 KiB (the bytes of a string or binary id). The document cap is checked on the result of an insert, a bulk insert (the batch is refused whole), a replace, an upsert and every update, `arr.$[]` and `multi` included, so an update that shrinks a document passes; the id cap on those writes and on every route that names an `_id` (`GET`, `PUT` and `DELETE` on `/docs/{id}` and the vector by-id routes), and both over MCP. Peers, snapshot, repair, rewind, restore, migrations and TTL expiry are not checked. A client library that keeps a list of error codes adds `document_too_large` and `id_too_large`, both retry `no` ([ADR-250](docs/decisions.md#adr-250--size-caps-at-client-admission)).

**Breaking:** idempotency keys, which 0.52.0 added, are removed: the `Idempotency-Key` header, the MCP argument `idempotency_key`, `cluster.idempotency_keys`, the capability `idempotency-keys`, `idempotencyWindowSecs` on `GET /v1/version`, the seven `kimmy_idempotency_*` series, the error codes `idempotency_key_reused` and `idempotency_key_in_flight`, the response header `Idempotency-Replayed`, the OTLP instruments `kimmy.idempotency.*`, and `skipped` and `resumed` on `update` and `delete` answers. **What you meet now:** an `Idempotency-Key` header is ignored like any unknown header, on every route (0.52.0 refused it with `400` on the routes that did not take it), so a write retried with the same key is applied again and nothing says so; the MCP tools refuse an `idempotency_key` argument as an unknown field (an invalid-params error); a configuration that names `cluster.idempotency_keys` refuses to start. A key can promise that a retry is applied once only on the members that hold its record, and in a leaderless cluster that is not a promise a client can use ([ADR-249](docs/decisions.md#adr-249--idempotency-keys-are-removed)). A 0.52 backup that holds idempotency records restores on 0.52 only.

**Breaking:** the `Decimal128` creation gate of 0.51.0 is removed. `cluster.decimal128` is removed, and a config that names it, at any value, refuses to start. A document whose `_id` is a `Decimal128` and an index whose `partialFilterExpression` holds a `Decimal128` bound are always allowed. The `/readyz` key `decimal128_id_present` and the series `kimmy_decimal128_id_present` (OTLP `kimmy.decimal128_id_present`) are removed, as are the capability fact `decimal128` and the log warning that read the marker ([ADR-249](docs/decisions.md#adr-249--idempotency-keys-are-removed)).

## 0.52.0 - 2026-10-20

**Read before upgrading: `Idempotency-Key` is now refused where earlier releases ignored it, and a cluster refuses it on every route until its operator sets `cluster.idempotency_keys`.**

**Breaking:** `Idempotency-Key` is now refused with `400 bad_request` on every route that does not take it, where earlier releases ignored it: `find`, `count`, `aggregate` and every other read, schema changes, vectors, webhooks, users, roles, the backup, the health probes and `/mcp` itself, and `update` and `delete` with `explain: true`. It is also refused with `400`, naming the cause, on every route that does take it (insert, bulk, replace and delete by id, update, `find_and_modify`, delete) and on the MCP argument `idempotency_key`, while the member's gate is closed: while its `cluster.idempotency_keys` is `false`, or a live member says it does not carry idempotency records. In a cluster that includes the time until the operator sets `cluster.idempotency_keys`, which defaults to `false` when clustering is on (`true` with it off). While the only cause is a live member not heard from yet, which every restart and rejoin in a cluster causes for a moment, about one contact, the refusal is `503 peer_unheard` with `retry: wait` and `Retry-After: 1` instead, for at most the unheard lease (the longer of `ceil(peers / cluster.fanout) + 2` sync intervals and the time SWIM takes to declare a silent member down plus one sync interval: foca's suspect-to-down time, 4.8 s, and two 1 s probe periods per live peer): send the same request again, with the same key, to the same member. A client or proxy that stamps the header on every request breaks.

**Rolling and rolling back.** Member-at-a-time is safe. Schema still 5, `I_EPOCH` and entry kinds unchanged. Three tables added: `idempotency` and `idempotency_by_stamp`, and `idempotency_changes`, a node-local change log that no backup carries; 0.51.x never opens them. **Backup tags 12 and 13 added: a backup rollback boundary.** A backup this release takes of a store holding a record is refused by 0.51.x's `kimmyd restore`, which names the table it does not know; one of a store holding no record carries neither tag (the rows by stamp travel only beside a record) and restores there; a 0.51.x backup restores into this release with no records. **A refused restore leaves a `kimmy.redb` in the data directory: delete it before restoring an older backup there, and never start a node on it**, since 0.51.x opens it as a new, empty member with a new identity ([operations.md](docs/operations.md)). The wire gains optional fields that 0.51.x ignores: `records` on entries, replays, pushes and snapshot pages, a records position and a `records_base` in the snapshot cursor, `records_epoch` on snapshot pages, `replay`, `replay_records` and `records_ahead_of` on the ask for entries, and `replay_records` on its answer, on a replay page, on the replay's acknowledgement and on the vectors frame (a 0.51.x member answers a restored member's replay as a pull, which carries no records it does not hold), and `idempotency_records` in the facts block. **Set `cluster.idempotency_keys = true` only once every member runs 0.52.0, as its own configuration change and restart, never in the change that ships the binary** ([operations.md](docs/operations.md)). **Before rolling back to 0.51.x, remove `cluster.idempotency_keys` from the configuration; rolling back any member after setting it reopens the gap**: that member relays the keyed writes it holds without their records, and a retry on a member that pulled one through it can apply it a second time.

### Added

- **Idempotency keys** ([ADR-240](docs/decisions.md)). A document write (insert, bulk, replace and delete by id, update, `find_and_modify`, delete) may carry `Idempotency-Key`, one quoted string of 16 to 255 printable ASCII characters such as a UUID, and the MCP tools `insert`, `insert_many`, `update` and `delete` the argument `idempotency_key`. The member that applies the write keeps a record of it in the write's own transaction, so the same request sent again with the same key, after `outcome_unknown`, a dropped connection, a crash or a failed fsync, is answered with the first answer, marked `Idempotency-Replayed: ?1` (on MCP, `"kimmydb/idempotency-replayed": true` in the result's `_meta`), and nothing is written again. The record replicates with the coverage a window grants, whichever member relays the write, and with snapshot and repair pages, so a member that has received the write replays it too; a member that has not cannot know the key and applies the request a second time, so retry on the member that took the write. A keyed insert without `_id` gets an `_id` derived from the key and the request, a UUID **string**, which sorts apart from ObjectIds and falls outside an `_id` range over them. A `multi: true` update or delete that answered `partially_applied`, or whose answer never came, is recovered by sending it again with its key: it resumes and never writes a document twice. A key is remembered for `storage.oplog_retention_secs` after the write's last commit (24 hours by default), per principal and collection, **and outlives a drop of its collection for that window**: a retry after the collection was dropped and created again replays its first answer and writes nothing to the new collection, as MongoDB's retryable writes do, and until the name is created again the route answers `404` as for any missing collection; a request that changed nothing is not remembered. A key two members each accepted for a different request, before either held the other's record, is refused for every retry of either once their records meet (`422 idempotency_key_reused`): neither first answer can stand for it. See [http-api.md](docs/http-api.md) and [clients.md](docs/clients.md#retrying-after-an-unknown-outcome).
- **`cluster.idempotency_keys`**, whether this member takes keys: `true` by default with clustering off, `false` with it on. A member also refuses keys while any live member does not say it carries records (`idempotency_records` in the facts block, which every 0.52.0 member sends): its block says otherwise, its block does not decode, or no block of it has arrived for more than the unheard lease since it came up, was renamed or this member rejoined, when membership's unheard-peer `WARN` names it. While it refuses, the keyed routes answer `400` naming the switch or that member, or, when the only cause is a live member not heard from yet within that lease (it came up, or this member saw it rejoin, a moment ago), `503 peer_unheard`, `retry: wait`, with `Retry-After: 1`, naming it; a member that refuses decides over one not heard from. `idempotency-keys` is not listed either way.
- **Three error codes, for the client libraries' lists:** `idempotency_key_reused` (`422`, retry `no`: the key names a different request on this member, or two requests met under it) and `idempotency_key_in_flight` (`409`, retry `wait`, `Retry-After: 1`: a `multi: true` request with the key is still running on this member, or another retry of it is being answered there), both logged at `INFO`; and `peer_unheard` (`503`, retry `wait`, `Retry-After: 1`, not logged: a gate closed only because a live member has not been heard from yet, within the unheard lease of its coming up, rename or this member's rejoin; the idempotency-key gate's and the `Decimal128` gate's). Client libraries keep their own code lists and read an unknown code's `retry` class meanwhile. On MCP the `503` is the tool error whose `data` carries `"retry": "wait"` and `retry_after_secs`.
- **On `GET /v1/version`**, the capability `idempotency-keys`, listed only while the member takes keys, and the field `idempotencyWindowSecs`, how long this member remembers a key. On `update` and `delete` answers, `skipped` (present above 0) and `resumed` (present on a resume). The response header `Idempotency-Replayed`.
- **Seven series**: `kimmy_idempotency_requests_total{outcome}` (`applied`, `replayed`, `resumed`, `reused`, `in_flight`, `gated`), `kimmy_idempotency_peer_replays_total`, `kimmy_idempotency_records` (a gauge), `kimmy_idempotency_records_received_total{via}` (`pull`, `push`, `replay`, `snapshot`, `repair`), `kimmy_idempotency_records_undecodable_total`, `kimmy_idempotency_records_unfit_total{path}` (`pull`, `push`, `replay`: frames and replay pages that could not carry the records they must, which should read 0) and `kimmy_idempotency_records_collected_total`, bridged to OTLP as `kimmy.idempotency.*` (one instrument per outcome and per way). **Logs**: `INFO` `resumed a keyed write that had stopped` (`db`, `collection`, `origin`, `matched`, `modified`, `skipped`) and `DEBUG` `replayed a keyed write` (`db`, `collection`, `origin`, `age_ms`); the retention pass's `collected expired records` gains `idempotency_records`; a `WARN` when the records a frame or a replay page must carry do not fit one (counted in `kimmy_idempotency_records_unfit_total`); and an `INFO` for a records-only snapshot page, for a partial window or a replay page of records alone (records that overfill a frame only together cross that way, ahead of the entries they ride), for a snapshot or replay records cursor whose base is of another log, for a snapshot page refused because it answered the zero records base from a log begun since, and for a start that begins the change log over restored records.
- **`vector.index_cache.build_concurrency`** (default `1`, at least `1`): how many HNSW graphs are built at once, on builder threads off the request path ([ADR-245](docs/decisions.md)).
- **`kimmy_vector_graphs_stale`** (OTLP `kimmy.vector.graphs.stale`): HNSW graphs served while they are rebuilt. **`kimmy_vector_graph_builds_pending`** (OTLP `kimmy.vector.graph.builds_pending`): HNSW builds queued or running, including a collection with no graph; roll the next member when both read 0. **`kimmy_vector_graph_unreached_sample`** (OTLP `kimmy.vector.graph.unreached_sample`): the highest sampled score of vectors that could not find themselves among the graphs this process built ([ADR-241](docs/decisions.md)). A client or dashboard that pins `/metrics`' exact series set must add all three.

### Changed

- **The `Decimal128` gate answers a live member not heard from yet with `503 peer_unheard`, where 0.51 answered `400 bad_request`** ([ADR-238](docs/decisions.md), amended by ADR-240). With `cluster.decimal128` set, creating a document with a `Decimal128` `_id`, or an index with a `Decimal128` partial-filter bound, is refused while a live member cannot be seen to hold one. When the only cause is a live member whose facts block is not held yet (it came up a moment ago, or a SWIM rename or rejoin dropped its block, as every restart in a roll does), the answer is now `503 peer_unheard`, `retry: wait`, with `Retry-After: 1`, for at most the unheard lease (the longer of `ceil(peers / cluster.fanout) + 2` sync intervals and the time SWIM takes to declare a silent member down plus one sync interval: foca's suspect-to-down time, 4.8 s, and two 1 s probe periods per live peer) from its coming up, rename or this member's rejoin, and the same request sent again once it is heard is taken. A live member still not heard from at the lease's end, one whose block does not decode, and one whose block says it cannot hold one (a build before 0.51) are answered `400`, and decide when both causes hold. A member rolled back to 0.51 answers `400` for both.
- **A keyed `update` or `delete` with `multi: true` that runs past one chunk never touches a document written after its first write, by anyone, and counts those matches in `skipped`** ([ADR-240](docs/decisions.md), amending ADR-086). This holds on a fresh attempt as well as a resumed one; `resumed: true` appears only when an attempt continued one that had stopped. In a leaderless cluster two attempts of one request can run on different members at once, and the rule keeps any of them from writing on top of its own effect, so a keyed `$inc` lands once per document. A client that needs every current match written sends the request without a key, for an idempotent update, or uses the marker pattern in [http-api.md](docs/http-api.md#a-request-that-was-partly-applied). Unkeyed writes, and keyed ones that fit in one chunk, are unchanged. MongoDB's retryable writes exclude `updateMany` and `deleteMany` altogether. A request's last full chunk looks ahead for its end and writes `done` with its own entries; when the end is found only by a later chunk that writes nothing, a retry on a member that took the last writing chunk and not that commit is answered as a resume (`resumed: true`, its counts cumulative, the request's own writes counted in `skipped`, nothing written twice) rather than as a replay.
- **Every vector index rebuilds once after the upgrade, on each member** ([ADR-241](docs/decisions.md), [ADR-245](docs/decisions.md)). A snapshot 0.51.x or earlier saved holds a graph built by `hnsw_rs` 0.3.4 (see Fixed). It still serves its collection's searches, logged once (`adopting an HNSW snapshot a build before 0.52.0 made as behind`), and the first search queues the rebuild on a builder thread; no search waits for it, and the old graph serves until the new one replaces it (`a rebuilt HNSW graph replaced the one served meanwhile`). Measured with 384-dimensional vectors, a rebuild takes 13 s at 10,000 vectors and 4 to 13 minutes at 100,000, one at a time unless `vector.index_cache.build_concurrency` says more. `kimmy_vector_graphs_stale` and `kimmy_vector_graph_builds_pending` count the graphs still to be rebuilt on a member and fall to 0 as they land. See the operations guide of that release. The snapshot format is unchanged and this is not a rollback boundary: a 0.51.x member loads and serves the graphs 0.52.0 saved (it ignores the field that marks them) and rebuilds nothing. Remove `vector.index_cache.build_concurrency` from the configuration before rolling back, if it was set: 0.51.x refuses a configuration that names it.
- **A member that sees a peer come up or restart exchanges facts blocks with it at once** ([ADR-247](docs/decisions.md)). A peer that sees a member come up or renamed, and a member that rejoins the cluster, now dials that member (each live peer, on a rejoin) and exchanges blocks on the opening frame pair of a sync round, instead of waiting for the next sync contact. After a restart each peer used to hold the member live with no block, its `Decimal128` net closed and the member no ownership candidate there, for up to about `cluster.sync_interval_secs` (at most 5.3 s at the default; a median of 3.3 to 4.8 s when idle, 0.1 to 1.1 s under write load); that now lasts about one contact, and the same for the restarted member's own view of its peers. At most one exchange is started per member per sync interval; one asked within the interval of the last, after the member's block was dropped (a second restart, a step of a renewal walk), starts at the interval's end; one that fails leaves the blocks to the next sync contact. No frame is new. **Rollback:** nothing is stored; a 0.51 member makes no exchanges and holds its peers unheard until its first sync contact with each, as before.

### Fixed

- **A snapshot, scoped repair or converge page of large documents could exceed the 64 MiB frame, and the pull then asked for the same page for ever.** A page carried up to 512 documents and tombstones whatever their size, so 512 averaging more than about 128 KiB made a page larger than a frame: the sender refused to write it and closed the connection, and the requester, told nothing, asked for the same page again every round. A member below a peer's horizon never caught up, and a repair was abandoned and planned again without end; the only trace was the sender's `peer connection failed`. A page is now bounded by bytes as well as by count: its idempotency records and its documents and tombstones share one budget, 63 MiB, what a frame holds less 1 MiB, less the page's definitions and drops; a document's `_id`, and the key of the cursor the page ends at, are counted at the size they cross in (a binary `_id` and a cursor's key cross as arrays of integers, about ten bytes a byte); and a row that does not fit goes first on the next page. A row no page can carry is refused by name: a document or a `find_and_modify` record larger than that, which cannot replicate in a window either, or a document whose `_id` is so large (over about 3 MiB of binary or 5 MiB of string) that the cursor naming it does not fit with it. The sender logs `WARN` `a snapshot page cannot be served` and answers with a fault naming the row (a document's collection and `_id`, a record's collection) and its size, rather than closing; an `_id` is named by its kind, its length and its first 24 bytes, never whole, and the `WARN` is said once per row per five minutes. A converge repair's bound now counts the documents and tombstones its pages carried rather than its pages, so pages cut short by bytes, or carrying only idempotency records, do not end it before it has walked the collection. Found in 0.51.0. No configuration, table or schema change.
- **A restarted cluster member is taken by its peers at once.** Every start used to make the member's SWIM identity at incarnation 0, and a peer holding a higher incarnation for its address refused it, so the member renewed one step at a time (logging `rejoined the cluster` at each) until it passed the identity its peers held, and each step dropped the facts blocks it held from its peers, closing the gates that wait for every live peer's block (the `Decimal128` gate among them) until its next sync contact. Each restart its peers noticed added a step: with 10 s of downtime the rejoins per restart were 1, 2, 3, … 20 over 20 restarts, and a member that came back to an identity its peers suspected was declared down again about 5 s into its run. The member now keeps its incarnation in **`kimmy.swim-incarnation`** in the data directory and starts one above it, so a restart makes no rejoin and each peer renames the member once ([ADR-242](docs/decisions.md)). A start with no file (the first start of this release, a wiped data directory, a restore into a new one) starts at 0 and renews past its peers once; after a stop shorter than SWIM's down time (about 6.5 s) it may renew once more about 5 s into its run, when its peers declare down the identity it walked back to; a file that does not hold a number, or holds 2^63 or more, does the same, with a `WARN`. **Rollback:** 0.51 never opens the file; a member rolled back to it renews past the incarnation its peers hold once, a few milliseconds a step, and may renew once more about 5 s later after a short stop ([operations.md](docs/operations.md#rolling-back-and-kimmyformat)).
- **A member the cluster declared down while it was paused or cut off could stop failure detecting for good after it rejoined.** A member that learns it was declared down from a peer's `TurnUndead` (the message a peer sends the moment it declares a member down, which a paused or partitioned member reads first when it is back) rejoins under a new incarnation, and the SWIM library it runs on (foca 2.0.0) then left it disconnected: it probed no peer, gossiped and announced nothing and acked no ping, while still counting every peer it knew as live. Members that died meanwhile stayed in its member set, its `kimmy_cluster_members` gauge, `/v1/topology` and the ownership computed over them, until a live peer happened to reach its new identity, and never if every peer it could hear from was paused or gone. It now resumes probing as it rejoins, declares a dead peer down within SWIM's own timing (about 6.5 s), and is seen live again by the members that are. And a member that holds no live member announces itself, at most once a second as discovery offers its seeds, to every member it still knows as well, so two members that both rejoined with every seed gone find each other. No configuration, wire, table or schema change, and not a rollback boundary.
- **Vector search could not return part of every collection of 500 vectors or more, whatever the query.** The HNSW library (`hnsw_rs` 0.3.4) stored the reverse edge it adds for a new point at that point's top layer instead of the layer the edge was found on, so a point drawn above the bottom layer could be left with no edge into it there, and no search reached it, at any `k`, until a rebuild redrew the graph (and left others out). Measured with every vector checked: 0.75% to 3% of a 400-vector collection, 0.8% to 2.1% of 1,000 vectors of 384 dimensions (and one graph in twelve 34.6%), 4.4% to 5.2% of 10,000; on data of low intrinsic dimension, nearer what an embedding model writes, 1.6% to 2.4% at every size. The exact scan, and the keyed join a small filter uses, always saw them. Graphs are now built by `hnsw_rs` 0.3.5, which stores the edge at the right layer, and a build then links every point the library's insertion still leaves with no edge into it (0.1% of such data at 10,000 to 100,000 vectors under 0.3.5 alone), from its nearest linked points, through one function kimmydb's copy of the library adds (`vendor/hnsw_rs`) ([ADR-241](docs/decisions.md)). Measured again, no vector is out of reach in any graph up to 1,000 vectors, nor in the realistic data up to 100,000, where 0.02% are hard to find at the build check's search effort. Every graph is rebuilt once (see Changed). A build is now retried, in another insertion order, only if its linking leaves a point cut off; a build whose sampled vectors fail to find themselves is logged as a warning and served.
- **A filtered vector search could return fewer than `k` hits when its filter admitted more than 1,000 documents but only a small share of the collection.** Such a search walks the graph and discards the candidates its filter refuses, and the walk asked for a fixed number of candidates, so at 1% of 100,000 documents admitted it returned about four hits of ten, and at 2% about six. The walk is now widened by the share the filter admits, retried once if it still comes back short, wider by the share of its own candidates the filter admitted, and then replaced by reading the admitted documents' vectors by key, so a filtered search returns `k` hits whenever `k` admitted documents have vectors. Measured at 100,000 documents, 1%, 2% and 3% admitted: `k` of `k` in every search, the graph answering each. A filter that refuses the documents nearest the query and admits most of the rest can still need the read by key, which costs the admitted set (about 2.5 s for 80,000 documents of 384 dimensions); it stops at the request's deadline and answers `503` `timeout`, as a request that runs out of time does. `vector_search`, `hybrid_search`'s dense half and `$vectorSearch` alike.
- **A torn or garbled HNSW snapshot made `kimmyd` exit or abort at that collection's first search, and again on every restart** (0.51.0 and every earlier release). The library's loader ends the process with exit status 1 on any vector it cannot read, so a data file cut short, which a crash soon after a snapshot was saved could leave, took the node down the first time a search opened it; the snapshot stayed on disk, so the next start went down at the same search. A corrupt count or length in either file aborted the process instead, and a vector length shorter than the width was read past the end of its buffer. The load's panic guard saw none of these. A snapshot's two files are now read and checked before the library is handed them, and anything its loader would exit, abort, read out of bounds or panic on is refused (`discarding an unusable HNSW snapshot`, with `graph dump: …` naming what is wrong) and the graph rebuilt. A save now syncs the files and their directory before the rename that publishes them, and the parent directory after it.
- **A vector too large to score could make a vector search panic.** A component of 2^64 (about 1.8e19) or more is a finite 32-bit float whose square is not, and the squares of smaller ones can still sum past `f32::MAX` (two of 1.31e19). The exact scan, which sums the squares in 32-bit floats, scored either kind 0. The HNSW library multiplies in 32-bit floats and sums in 64-bit, so its cosine distance between two vectors is NaN, on which an assertion in it panicked, only when both hold a component of 2^64 or more: a search for such a vector itself panicked, as did a graph build whose self-check or linking searched for it, and a garbled snapshot holding one loaded and then panicked at such a search; other searches went through, and on the other kind only the exact scan failed. A client could store one through the vectors route, and a provider could answer with one. Such a vector is now refused where it enters: a client's chunk or query vector with `400` (`chunk N has a vector too large to score`, `query vector is too large to score`), a provider's answer as unusable (its batch stays stale and is sent again; a query's answers `502`), and a snapshot holding one is refused and rebuilt ([ADR-241](docs/decisions.md)).
- **A member rewound by `kimmyd restore --until` after a retention pass left its cluster diverged for good.** The rewind rebuilt the member's version vectors from the oplog it kept, so an origin whose entries retention had collected, the member's own among them, fell below them or out of the vectors. A peer that had not taken one of those entries, a collection's drop among them, was never told it lacked it, and a whole-database page from the member could not carry the drop (the receiver logs `a whole-database page denied a collection with a stamp its sender's own coverage does not name; ignored`). A rewind now lowers each vector to its target, and below it only as far as a document it puts back to an earlier value asks, so the member also takes again the writes of that document it had judged against a write the rewind discarded; it does so in the transaction that removes the entries ([ADR-243](docs/decisions.md)). For a member rewound by 0.51 or earlier that has rejoined, see [Point-in-time restore](docs/operations.md#point-in-time-restore). **Rollback:** not a rollback boundary; 0.51 reads the vectors and the rewind record as this build leaves them, and on 0.51 a rewind rebuilds the vectors from the oplog as before.
- **A start after a rewind stamped its writes inside the range the rewind discarded.** It resumed the clock from the oplog's tail and the version vectors, which no longer name what the rewind discarded or the tombstones it minted, so on a member whose clock led its wall clock the next writes took stamps in that range, the very stamp of a discarded entry among them, below a peer's discarded write, and below the rewind's own tombstones. A start now resumes the clock past every stamp a rewind's record names, and a rewind mints no tombstone ([ADR-243](docs/decisions.md), [ADR-246](docs/decisions.md)). **Rollback:** not a rollback boundary; the record keeps its layout, and on 0.51 a start does not resume past it.
- **A rewind could delete across the cluster a write it was meant to keep.** `kimmyd restore --until` removed a document whose earliest entry after the target is an insert with a tombstone stamped at the rewind's clock. When the member had taken a write of that document at or below the target from a peer after the insert, the write lost to the insert and was never appended, and the tombstone outranked it: the member never took the write again, whether it alone or every member was rewound, and once the member wrote anything again a page from it could carry the tombstone to the peers that kept the write and delete it there. A removed document now leaves no tombstone, and the rewind lowers the member's version vectors so that it asks its peers again for the writes of the document it had judged, down to the oplog horizon ([ADR-246](docs/decisions.md)). A change-stream token naming an entry a rewind discarded is refused (`410`) even when a peer has since sent the entry back, as the change-stream guide says; before, a token naming an entry of a document the rewind had put back to an earlier value resumed from the entry's new place in the arrival order and passed over the entries taken in between. A member rewound by 0.51 or earlier still holds such tombstones. Restoring it again from the same backup with this release removes them only while no peer has taken one. Once a peer has, the write is deleted on every member that took the delete: insert each document again, through any member, with its value taken from a member that was not rewound, as it stood before the delete reached that member, and never from the rewound member's own backup from before the rewind, which holds the write the rewind undid ([Point-in-time restore](docs/operations.md#point-in-time-restore)). **Rollback:** not a rollback boundary; 0.51 opens a store this build rewound, with the removed documents absent.
- **A rewind put back a document's version from a collection life a drop had ended.** `kimmyd restore --until` to a target after a collection was dropped and created again put a document back to its latest entry at or below the target even when that entry was written before the drop, so the rewound member held a document the other members did not, and no sync or repair removed it. A collection's id is derived from its name, and the purge removes a dropped life's documents but not its oplog entries. A rewind now takes a document's value at the target only from entries of the life standing there, by the rule the apply path judges an arriving entry by: such a document is removed, with no tombstone, when its first entry after the target is an insert, and refused, named in the error, otherwise. A rewind past a drop that reached the member by a snapshot page, which leaves a tombstone and no oplog entry, is now refused as a schema change after the target, as one past a drop entry is; it used to go ahead and write the dropped collection's document under the id of a collection that no longer exists ([ADR-248](docs/decisions.md)). For a member rewound by 0.51 or earlier across a drop and re-creation, see [Point-in-time restore](docs/operations.md#point-in-time-restore). **Rollback:** not a rollback boundary; 0.51 opens a store this build rewound.
- **A member restored from a backup could miss writes for good.** A backup does not carry the record of which oplog entries a member holds as state (a snapshot page's rows, a scoped or digest repair's), and the restored store's first open raised both version vectors over those entries. The member's pulls then started past whatever their origins had written below them, so a document written there and never touched again never reached it, nor any member that took that origin from it, and a snapshot the member was part-way through when the backup was taken lost its later pages the same way. `kimmyd restore` now marks every restored oplog entry above the backup's version vector as held, as the member it came from held it, so the restored member claims the backup's vector and takes the rest again from its peers ([ADR-244](docs/decisions.md)). No format, wire or schema change, and not a rollback boundary. A member restored by 0.51 or earlier keeps what its open claimed, and a member that synced from it may lack the same documents: the operations guide of that release says how to check every member and what to do.
- **A vector search of a collection whose graph was being built waited for the build, past the request's timeout** (0.51.0 and every earlier release). A search that found no usable graph built it inside the request, and every other search of the collection arriving meanwhile waited for that build and its save: seconds at 10,000 vectors, minutes at 100,000, which `server.request_timeout_secs` could not cut short. Builds and saves now run on builder threads ([ADR-245](docs/decisions.md)). A search meanwhile is answered by the graph the collection had, and a collection with none by an exact scan of its vectors, at most two at once per collection, each held to the request's deadline and answering `503` `timeout` past it (a scan of 100,000 vectors of 384 dimensions takes about 1.4 s).

## 0.51.0 - 2026-10-17

**Read before upgrading, three things for Decimal128 and a fourth for vector search.**

**(a) Breaking: a `Decimal128` is compared, ordered and keyed by its exact value** ([ADR-238](docs/decisions.md)). A stored decimal used to rank equal to every number, so `{v: {$eq: 999999}}` matched `{v: Decimal128("1.5")}` and `$ne` could never exclude it. It now equals exactly the numbers of the same value, across `Int32`, `Int64`, `Double` and `Decimal128`, and **`Decimal128("0.1")` is not `Double(0.1)`**: the double is slightly above one tenth. Filters, sorts, `$expr` comparisons, `$cmp`, `$in`, `$indexOfArray`, the `$min` and `$max` accumulators, the update `$min`, `$max`, `$pull` and `$pullAll`, and the `$ne` and `$nin` of update, delete and count change their answers: `deleteMany({v: {$ne: 999999}})` now deletes the decimal documents. `$group`, `$addToSet`, `$lookup` join keys and the set operators identify equal numbers and decimals as one member. A unique index reports a violation between equal values of different types. `$sum` and `$avg` answer `400` on a `Decimal128` operand where they skipped it and answered a wrong total.

**(b) The first start of 0.51.0 migrates the store before it serves, and is a rollback boundary to 0.50 and 0.49** (storage schema 5; `kimmyd restore` of a 0.50 backup runs the same migration inside the restore command, before it reports `restored`). Every number key on disk changes, so every document with an integer `_id` is re-keyed and every non-vector index is rebuilt. Measured on the lab host, cold, 2,000,000 documents with integer `_id`s and three indexes took **15.6 to 19.3 minutes** from the container's start to a serving node (the first run: re-key 6.3, index rebuild 11.8, oplog walk 1.1); a store with string or ObjectId `_id`s has no re-key. The start logs the time to plan from as a range, `estimate_secs_low` to `estimate_secs`, the upper figure being a spinning disk with a cold page cache; plan on the upper one. It needs free space: the start refuses, naming the figures, when there is too little, and a refused start leaves every row, the sidecar and the schema as they were, so 0.50 still opens the store (the open's own table commit, which 0.50 makes too, may have touched the file; a store with no free page can hit `ENOSPC` at that first commit on a filesystem that allocates a file's extended length, such as HFS+ or ExFAT). From the moment the sidecar is raised, a 0.50 or 0.49 build refuses the store (it leaves `kimmy.redb` and `kimmy.format` as they were and adds no file, but rewrites `kimmy.last-exit` to record the failed start, which a later 0.51.0 start reads with no effect); **the way back is a backup taken before the upgrade, so roll with `BACKUP=true`.** A member that is down for the migration for longer than `storage.oplog_retention_secs` returns by a whole-database snapshot. **The rebuild reports every unique collision it finds, so a replication-merged duplicate that a schema 4 store already reported is reported again, once, on every member** (`/violations` deduplicates it; change streams and webhooks do not). The first start also walks the oplog once. See the operations guide of that release.

**(c) A `Decimal128` `_id`, and a partial index with a `Decimal128` bound, are refused until the operator declares `cluster.decimal128`.** Set it only once every member runs 0.51.0 and has finished its migration, and as a change of its own, never in the change that ships the binary: a 0.50 or 0.49 member cannot decode a decimal `_id` and never retries a definition it refused. It defaults to `true` with clustering off and `false` with it on. A durable marker (`kimmy_decimal128_id_present`, and `decimal128_id_present` on `/readyz`) records that a decimal `_id` exists; once it does, a member can no longer be rolled back by wipe and resync. A 0.50 or 0.49 binary refuses a configuration that names `cluster.decimal128`.

**Rolling.** Member-at-a-time is safe. Every key on the wire, in a cursor token and in the cut digest keeps the schema 4 form, so a 0.50 and a 0.51 member compare and repair exactly as two 0.50 members do; a 0.51 member's tombstone horizon resets at its first start. Two differences outlast a member's own upgrade only until it migrates: a 0.51 member refuses or reports a decimal pair in a partial unique index that a 0.50 member accepts, and TTL deletes follow whichever member owns the collection's expiry.

**Read before upgrading: the first start re-embeds every document with a binary `_id`, once.** Vector chunks were stored under the `_id`'s display text, under which every binary `_id` of one length was the same; they are now stored under an encoding that tells every two documents apart ([ADR-239](docs/decisions.md)), and each server-embedded collection is rechecked: the owner re-embeds every document keyed by a binary `_id` (every UUID) once, one provider call's worth each, and moves the chunks of a String `_id` that begins with `~`, is 24 lowercase hex digits or is an integer's decimal with no provider call. ObjectId, integer and every other String `_id` keep their chunks where they are. A single node rechecks at its first start; a cluster member rechecks what it owns at its first start, once its ownership has held, and again when every live member runs 0.51.0. Client-supplied (`byo`) collections keep their vectors, read as they are, until the client's next `PUT`. **One loss during a roll**: a 0.50.x member that deletes a document whose `_id` is a String equal to an integer's decimal or an ObjectId's hex (`"7"` beside `7`) removes the integer's or ObjectId's vectors too, on every member; that document is re-embedded by the recheck when the roll finishes. [ADR-239](docs/decisions.md#adr-239--a-vector-chunk-id-is-an-injective-encoding-of-the-source-_id-keeping-the-050-form-where-it-was-unambiguous) has the roll and the rollback.

### Added

- **A `Decimal128` has a place in the order.** It is compared exactly against every number, sorted among them, indexable (a `Decimal128` at an indexed path is keyed, and answers range queries), usable as a filter operand, a sort key, an expression literal, a partial-index bound and an update operand, and can be an `_id` (an integral one that fits `i64` is the `Int64` id of that value, with its stored `_id` unchanged).
- **`cluster.decimal128`** and the capability `Facts.decimal128`, with the gauge `kimmy_decimal128_id_present` (OTLP `kimmy.decimal128_id_present`), the `/readyz` field `decimal128_id_present`, and a WARN once per peer and every ten minutes while the marker is set and a live peer cannot hold such an id. A creation refused by the switch answers `400` and names it and the peers that block it.
- **`/readyz` reports each step of the migration** with its own phase and count: `preflight` (the documents with a number `_id` that the first 0.51.0 start on a 0.50 store reads to size the free-space check it makes before it changes anything; a store whose `_id`s are not numbers skips it, and a stop during it leaves the store as 0.50 left it), `migrating` (rows re-keyed), `draining` (entries removed from an index) and `refilling` (documents walked to rebuild a collection's indexes).

### Changed

- **A number key is exact and variable length** ([ADR-238](docs/decisions.md)): `exp ‖ esc(M) ‖ END`, where `M` is the first 128 bits of the value's binary expansion with trailing zero bytes stripped and `END` says whether any later bit is nonzero. An `Int64` key is 7 bytes where it was 12. See [key-encoding.md](docs/key-encoding.md).
- **A decimal at a partial filter's path is decided by the filter, by its exact value.** A partial index holds exactly what its filter selects. **A TTL partial index can now expire documents holding a decimal at its filter path that 0.50 never expired** (`{tier: {$lt: 3}}` over `tier: Decimal128("1")`), **and the reverse**: a document a `$gte` filter selected only because its decimal ranked equal to the bound is now kept. The deletes are ordinary replicated deletes, irreversible except from a pre-upgrade backup, and the migration logs `now_selected` and `now_not_selected` for each TTL index before the first expiry pass. **A partial unique index enforces on decimals at its filter path**: a write 0.50 accepted can be refused, and standing duplicates are reported on upgrade (`/violations`, `kimmy_unique_violations_total`, a log line) and then refuse an update that keeps the key.
- **An operator that takes a whole number takes a `Decimal128` of whole value, as it takes the double of it.** `$arrayElemAt`, `$slice`, `$range`, `$substr`, `$size`, `$mod` (its operand, and a stored decimal it is tested against, truncated toward zero as a double is), `$limit`, `$skip`, `$push`'s `$position` and `$slice`, sort directions and projection flags read a decimal as the double of the same value; a fraction, NaN or an infinity is refused where a double's would be. A decimal component of a `$vectorSearch` query vector stays refused (it would have to be rounded to a 32-bit float).
- **A unique index can now report a violation between two values of different types** that are equal (`Int64(1)` and `Decimal128("1.0")`).
- **Creating a partial index with a `Decimal128` bound is refused until `cluster.decimal128` is set** (see (c) above); a replicated, restored or repaired definition is always applied.
- **`/readyz` gains a key** (`decimal128_id_present`), and its `phase` gains `preflight`, `draining` and `refilling`: a client that pins the exact key set or enumerates the phases must add them.
- **The HNSW snapshot on disk is format 3**, keyed by the id each chunk is stored under. A format-2 snapshot is refused and the collection's index rebuilt on its first search after the upgrade, once per vector collection on each member; a 0.50.x member refuses a format-3 one and rebuilds in turn.
- **During a roll** a 0.51.0 member reads a 0.50.x member's chunks for binary and reserved-String documents and moves or re-embeds them, while a 0.50.x member finds a 0.51.0 member's only by a full scan; each move of a collection's ownership between the two builds costs one provider call per such document, and the members converge. Each member now says in its facts block which chunk-id format it writes (`vector_chunk_ids`, an optional field a 0.50.x member ignores), and when every live member says 0.51.0's (about 30 s after the last 0.50.x member stops) the owners recheck their collections once more, for what a 0.50.x member wrote after a document was last judged; what that member wrote that no peer had pulled before it stopped is judged when it returns, by its own rescan of the collections it owns. Not a rollback boundary: no schema, codec or configuration key changed, but a store rolled back to 0.50.x keeps the chunks 0.51.0 wrote for such documents, finds them only by full scans, does not remove them with their document, and has the shared chunk sets again.

### Removed

- **The `undecidable` field of an index, `explain`'s `undecidableCandidates`, `kimmy_index_undecidable_total` and the OTLP instrument `kimmy.index.undecidable`** ([ADR-185](docs/decisions.md) is superseded). Breaking for typed clients: the openapi `Index` schema no longer requires `undecidable`. Remove any dashboard or alert built on them. `kimmy_index_unkeyed_total` and `unkeyed` no longer count a `Decimal128`, which has an exact key.

### Fixed

- **A `$numberDecimal` text that is not a number is refused, not stored as one (Breaking).** The JSON edge read `{"$numberDecimal": …}` with the `bson` crate's parser, which took an empty coefficient as zero and a `+` where the digits start: `""`, `"."` and `"+"` were stored as `0`, `"-"` as `-0`, `"++1"` as `1`, `"-+1"` as `-1`, `"0+5"` as `5`, `"e100"` as `0E+100`, and `"E+1"`, `".e+1"` and `"+.E+1"` as `0E+1`: 13 of the 99 syntax errors of the General Decimal Arithmetic suite's `dqBase.decTest`. A blank imported price was stored as zero. The text is now read by kimmydb's own parser, in the General Decimal Arithmetic syntax and exactly (a value that would need rounding, an underflow or an overflow is still refused), and anything else is a `400 bad_request` naming the text and the reason (`invalid $numberDecimal: "": not a decimal number: …`), in a write, a filter and a pipeline alike. A client that sent one of these texts got a `200` and a stored number; it now gets a `400`. Documents already stored are unchanged. A NaN may now carry a payload (`NaN123`), shown as `NaN` like every NaN. No released `bson` fixes the parser (3.1.0 is the latest).
- **A JSON number is stored as the double it denotes, to the last bit; every release before this one stored some of them one unit in the last place off.** The release build parsed JSON numbers with `serde_json`'s fast float path, which rounds wrongly for a decimal literal that is long (about 16 or more significant digits) or extreme (a large or small exponent): the parse came out one unit in the last place off for about a third of such inputs (`2.2250738585072011e-308` was stored as `2.2250738585072014e-308`, a different double). The correctly rounded parser was on only in test builds, through a test-only dependency, so no release ever had it. `serde_json`'s `float_roundtrip` feature is now declared by the workspace, and 0.51.0 parses every literal exactly. **Values already stored are not corrected:** the original text is gone, and a stored double cannot be told from a correctly stored neighbour without it. There is no cheap way to find the affected values; the candidates are the fields that were ever sent as long or extreme-exponent literals. Short literals (a price such as `19.99`, a coordinate to a few places, an integer-valued float) were never affected. An equality filter written with the same text now parses to the correct double, so it no longer matches a value stored one unit off; rewrite the value from its source to correct it.
- **A binary `_id` of any subtype but 00 was echoed as subtype 00, a value that finds nothing.** `insertedId`, `insertedIds` and `upsertedId` (HTTP and the MCP `insert` and `insert_many` tools), and the `ids` and `merged` of `GET .../violations`, were rendered from the document key, which folds a binary's subtype to generic, so a UUID `_id` (subtype 04) came back as a generic binary of the same bytes and `find {_id: <echo>}` matched nothing. Every one of them is now the `_id` as stored, subtype included; a generated ObjectId and an integer `_id` echo as before. A refused duplicate `_id` now names the value sent, the way a `$expr` refusal names its document (`Binary(0x4, <base64>)` where it said `bin(16 bytes)`, a string in quotes, an ObjectId as `ObjectId("…")`); the code and status are unchanged. The `WARN` `stored a document this index cannot key` names the document's `id` the same way, where a binary read `bin(16 bytes)` and named no document. **Not changed, and now documented in `docs/http-api.md`:** a change stream's and a webhook's `documentKey` and a `uniqueViolation` event's `documentKeys` and `merged` keep the subtype folded to 00, and a binary `_id` is still keyed by its length and bytes only, so `BinData(0, X)` and `BinData(4, X)` are one document (a second insert is refused, and writes of the two on two members merge into one): do not mix subtypes for one value. No key, stored record, oplog entry, wire message or digest changed, and not a rollback boundary.
- **A filtered `hybrid_search` (HTTP and MCP) could return documents outside the filter through its keyword half, and push admitted ones out of the top `k`.** The filter's admitted set was applied to the dense half only; the keyword half ranked every stored chunk of the collection, so a document the filter excluded came back with its `_id` and matched chunk text whenever it shared a query term, a filter that admitted nothing still returned such documents, and with `k` small or the lexical weight raised an excluded document could take every slot. The keyword half now admits a chunk by the same check as the dense half, before ranking it, and a filter that admits nothing returns nothing, as documented. Not an authorization bypass: a filtered search already requires `read` on the collection. `vector_search`, `$vectorSearch` and an unfiltered `hybrid_search` are unchanged. Computed by the member that answers, so no wire, table or schema change and not a rollback boundary; a member rolled back to 0.50.0 answers as before.
- **A vector collection keyed by binary `_id`s kept one document's vectors per id length.** A chunk was stored under its source `_id`'s display text, and every binary `_id` printed as `bin(N bytes)`, so every UUID in a collection shared one chunk set: a search returned at most one document per id length, each document read the last one embedded as its own and as current (so no rescan re-embedded the others), and deleting any of them deleted the survivor's vectors. A String `_id` equal to an integer's decimal or an ObjectId's hex shared that document's chunks the same way. Each chunk is now stored under an injective encoding of its source, binary subtype included, that keeps the old id for ObjectId, integer and every String that cannot be read as another type ([ADR-239](docs/decisions.md)); a document's chunks are read, judged and deleted by the document their record names, the ids 0.50 wrote included; and the first start rechecks each server-embedded collection, as above. No collision ever crossed collections, and members never diverged.
- **A filtered vector search could return a document its filter excluded, with its chunk text.** A filter's admitted set, the per-document cap and hybrid fusion compared documents by display text, so a filter admitting one UUID document admitted every UUID document in the collection, by both the keyed and the discarding join, and a filter on `_id: 7` returned the document `_id: "7"`. They now compare the `_id` itself, and the approximate index admits a candidate by the chunk's record after reading it, not by the id it is stored under. The search still needs `read` on the collection to filter, as before.

## 0.50.0 - 2026-10-16

**Read before upgrading, two things.**

**(a) Breaking: a database's drop now keeps the writes stamped after it** ([ADR-236](docs/decisions.md)), as a collection's drop does since 0.49.0. A write made into a collection of the database after the drop's stamp, through a member that had not yet heard of the drop, is kept, re-dated just above the drop, so the collection, and its database, can come back holding **only** the writes stamped after the drop. **Clock skew can cause it.** The way to avoid it is unchanged: confirm a drop on the members before writing through another one. A collection with nothing stamped after the drop is buried as before.

**(b) The divergence check now repairs what it finds** ([ADR-237](docs/decisions.md)), **on by default**. A confirmed cut-digest finding plans a document repair, which writes a row only where it is strictly newer than the one held (and a young lost insert); a confirmed definition finding plans the build of one plain index this member lacks and a peer holds. Everything else stays a finding for you, in words, in `docs/operations.md` ("The cut digest" and "The definition digest"). A loop guard judges every repair and backs off one that changes nothing. `cluster.divergence_repair = false` makes a member detect only, as 0.49.0 does. Nine series report it.

**Rolling and rolling back.** Member-at-a-time is safe, and 0.50.0 is **not a rollback boundary**: no `kimmy.format` schema (still 4), `I_EPOCH`, table, backup tag or entry kind changed.
- During a roll a 0.49.x member buries a collection a 0.50.0 member keeps under a database drop, and refuses it from a 0.50.0 member until it is upgraded; it repairs nothing, and a 0.50.0 member repairing from it writes no young lost insert.
- **Before rolling back to 0.49.x, remove `cluster.divergence_repair`, `cluster.repair_max_documents` and `cluster.repair_max_index_documents` from the configuration**: 0.49.x refuses to start on a configuration that names any of them.
- **A store rolled back to 0.49.x buries, at its next start, every collection 0.50.0 kept under a database drop, with the writes it kept**, so the members differ until they run one version. `docs/compatibility.md` has the two differences that outlast a roll.

### Added

- **The divergence check now repairs what it finds, in two cases.** (`cluster.divergence_repair`, on by default; `false` makes a member detect only, as 0.49.0 does. The count half's repair is unchanged and has no switch.)
  - **A confirmed cut-digest finding plans a document repair**: a scoped snapshot of the one collection applied as rows over rows the member already holds. A row is written only if strictly newer than the row held (live or tombstone); an id the member holds nothing for is written only if it is *young* (stamped after every tombstone cutoff either member has applied, so no delete of it can have been collected) and is otherwise counted `left` and logged, with the operator rule in [operations.md](docs/operations.md#the-cut-digest). No definition is restored, nothing is dropped, no cursor is stored, no coverage is granted.
  - **A confirmed definition finding plans a definition repair for one case**: a plain index this member lacks by name and a peer holds, built from the first page of the peer's scoped snapshot, at most one per repair. A unique index, a TTL index, a rival under the same name, a vector configuration, an index the peer dropped, an index of a buried life, an index this member dropped, and an index at or below the collected-through horizon stay findings for the operator, each counted in `kimmy_sync_definition_repair_indexes_total{result}`, and a repair that skips any index logs a `WARN` (`a definition repair left indexes it will not build`) with the count of each kind and the first ten index names. The build holds the single writer for its length; `cluster.repair_max_index_documents` bounds it.
  - **A loop guard** keeps a repair that cannot change anything from running for ever and a repair that works from hiding a bug that keeps producing the divergence: a repair is judged at the first compared digest after it ends and backs off 5 min, 15 min, 45 min, 2 h 15 min and 6 h when it did not help (a repair that wrote a row at or below the finding's cut lowers the level to 1); more than three clear-and-recur episodes in an hour stop the collection for six hours, with an `ERROR` and `kimmy_sync_digest_repair_stopped_collections`.
  - **A repair never takes the peer's ordinary replication.** After any document or definition repair pull to a peer, the next contact with it is an ordinary one; a document repair's round is at most 20 pages or 10 seconds, and a document repair ends, and is judged, after the collection's size at planning plus `cluster.repair_max_documents`. `kimmy_sync_repair_rounds_total` counts the count half's repair rounds only; the two new repairs have their own series. The loop guard keeps a member's state across a restart or a short cut of the peer (a member is forgotten only after 12 hours out of the live member list), stops a one-peer loop however many collections the member holds, and backs off at once after an abandon (three rounds that landed nothing) or a `dropped` page, and after three repairs in a row that end without a result for any other reason (a whole-database takeover, a cancellation while queued, a definition page without the collection). A plan the gates refuse (`disabled`, `too_large`) is counted once per standing finding, not at every contact. A refused definition build counts in `kimmy_sync_ddl_refused_total`.
  - New keys `cluster.divergence_repair`, `cluster.repair_max_documents` (2,000,000) and `cluster.repair_max_index_documents` (250,000). New series `kimmy_sync_divergence_repair_enabled`, `kimmy_sync_digest_repairs_total{outcome}`, `kimmy_sync_digest_repair_judgements_total{result}`, `kimmy_sync_digest_repair_rows_total{result}`, `kimmy_sync_digest_repair_stopped_collections`, `kimmy_sync_definition_repairs_total{outcome}`, `kimmy_sync_definition_repair_judgements_total{result}`, `kimmy_sync_definition_repair_indexes_total{result}`, and `kimmy_gc_tombstone_horizon_seconds`.
  - **A cut digest that compares equal quiets a suspended count finding of the same peer and collection**, so `kimmy_sync_divergent_collections` does not stay above 0 on a member taking steady writes after the two members hold the same documents (a count finding whose probe the gate keeps deferring is otherwise neither renewed nor cleared). The finding leaves the gauge and plans nothing, but the cooldown of its repair stands, so a peer that stops and moves in turn is not count-repaired at every stop; the next compared count probe clears it or confirms it again.
  - **A collected-through horizon** is kept: the cutoff of the last retention pass that removed a tombstone, raised inside each collector's removing transaction, reset to the start time on every start under a different build than the last (every upgrade and rollback) and by a restore, adopted by a completed whole-database snapshot, and offered on every snapshot page. **After each upgrade there is a young-repair dead time**: a lost insert older than the member's start is `left` for good until an operator re-inserts it.
  - **Rolling.** Member-at-a-time is safe. A 0.49.0 sender sends no horizon, so a member repairing from it admits nothing young and leaves every id it holds nothing for. A 0.49.0 member repairs nothing. **Rolling back:** `ClusterConfig` denies unknown keys, so a 0.49.0 binary refuses to start on a config that names any of the three keys, at any value; remove them first. No stored data depends on them.

### Changed

- **Breaking: a database's drop keeps the writes stamped after it, as a collection's drop does** (ADR-236, amending ADR-229's "writes and all"). A write made into a collection of the database after the drop's stamp, through a member that had not yet received the drop, was buried with the collection on that member and kept by a member holding a newer collection of the same name, and the count repair then replayed it back to some members and pages never did: the outcome depended on which member and which route, and two members could end holding different versions of one document for good. On every member and every route (entries, the count repair's replay, snapshot pages), for documents and for index and vector definitions alike, a collection the drop covers now keeps what is stamped after the drop and loses what is stamped at or before it, re-dated just above the drop. **So a collection, and its database, can come back after a database drop**, holding only the writes stamped after the drop, wherever such a write reached a member that had not heard of the drop; clock skew can cause it, as for a collection's drop since 0.49.0. To avoid it, confirm the drop on the members before writing through another one. A creation stamped at or before the drop is still refused everywhere, a collection with nothing stamped after the drop is buried as before, and the `written_after_the_drop` warning is gone (the write is kept, and logged `kept=true`). No table, schema, wire field, backup tag or entry kind changed. **Rolling back to 0.49.x**: a 0.49.x member buries, at its next start or database sweep, every collection this release kept under a database drop, with the writes it kept, while 0.50.0 members keep them, so the members differ until they run one version; and during a roll a 0.49.x member that holds such a collection when the drop arrives buries it with the write, and refuses the kept collection from a 0.50.0 member's snapshot, until it is upgraded and takes it back from a peer.

### Fixed

- **A member taking a snapshot was count-compared by its peers, which confirmed a divergence and pulled a repair from it.** A member part-way through a whole-database snapshot holds the pages it has applied as state its version vector does not name, and its vector stands still until the last page lands, so after three contacts its peers read it as stopped, compared its part-way document count, confirmed a count divergence (`kimmy_sync_divergent_collections` above 0 for the length of the snapshot) and pulled the collection from it as a repair. The count half of the check now defers while either member of a contact is catching up, counted as `deferred` in `kimmy_sync_divergence_count_probes_total`, no repair is planned from a member catching up and no count repair by one, as for the document and definition repairs, and a count repair's replay planned before the peer said it was catching up waits until it has caught up; all of it ends when the marker clears ([ADR-237](docs/decisions.md), addendum). 0.49.0 did the same, and its repair was a whole-database snapshot that marked the repairing member catching up. No wire field, series or setting changed: a member says it is catching up in the block it has sent on every contact since 0.43.0.
- **Concurrent drops and creations of one collection name could leave members different for good.** A convergence model test of three members over generated and exhaustively enumerated schedules found, and this release fixes (ADR-236): a drop a member ignored (its own collection was newer) was not passed on, so a member pulling from it never received the drop and kept a document of the life the drop ended; a creation of the name in the same millisecond as a drop, by a member that had not seen it, survived on some members and not on others, and a write into it was lost on those (the tie now goes to the drop everywhere); an index created on a member before the collection's newer life reached another member never reached that member, and neither did an index a snapshot page carried in a life it judged older; an index or vector configuration made after a drop, in a collection one member refused from a whole-database snapshot because it held the drop, never reached a member that kept the collection and took that member's snapshot; an index created in the drop's own millisecond by a member whose node sorts above the dropper's was kept by the member that swept it and refused by the others; an index or a vector configuration of the life a drop ended that reached a member while the drop's sweep was still running there (between two of its thousand-record chunks) was kept for good, and so was a vector configuration changed in the drop's own millisecond; a document deleted after a drop, on a member whose only later write to the collection was that delete, came back (the drop buried the collection with the delete, and a snapshot from a member that had not yet heard the delete wrote the document back, on every member by the snapshot route), and the collection now stands, empty, with the delete; a member whose clock trailed a creation or a drop that a snapshot had stored without moving its clock could mint its own drop or its own creation below it, and every other member undid the drop or refused the creation, or write below such a drop into a collection a snapshot installed over it, or into one whose floor that drop's sweep then took up to it, and every other member dropped the acknowledged write (the clock now passes every floor a member takes, at install and at a sweep); and members ended with different drop tombstones for one drop depending on the route it reached them by. What changes is what a member decides, the stamps it mints, and what it relays: it now passes on a drop it ignored and a creation its database's drop refused, as entries of kinds every build reads. No wire field, table, schema or entry kind changed. On the member that relays them, a change stream of the collection that stands passes over such a drop; a cluster-wide stream shows a `dropCollection` for a collection that still stands there, and a `createCollection` for one its database's drop refused there; a database stream shows the drop. During a roll a 0.49.x member keeps the old behaviour on each point, and members can differ in the same ways until the roll completes, with two exceptions that outlast it: a creation tied with a drop that a 0.49.x member applied stays where it was applied, and a 0.49.x member that buried a collection its database's drop covered, indexes and all, still serves an index or vector change stamped after the drop for as long as it retains the entry (a 0.50.0 member that lacks the collection stops at it once, and the 0.49.x member's snapshot of the collection, which holds nothing, lets it pass).

- **A member taking steady writes repaired a count difference over and over after it was gone, each time with a whole-database snapshot.** The cross-member check confirms a count difference on two compared probes and clears it on one that matches, and it defers the probe on every contact with a peer that trails the member and is moving, which is every contact while the member takes writes. A difference confirmed while a peer was away therefore stayed confirmed after the peer caught up, and the member repaired it again every 60 contacts with that peer (five minutes at the default interval) for as long as the writes went on: 340 repairs in eight hours in a test, with every member holding the same documents. And a count repair the peer could not serve from its oplog fell back to a snapshot of the whole database rather than of the one collection, and marked the repairing member catching up. A finding whose probe was deferred now plans nothing until a compared probe renews or clears it, and it still counts in `kimmy_sync_divergent_collections` meanwhile, so that gauge can stay above 0 on a busy member with equal data until the first quiet contact; and the fallback is a snapshot of the collection, which marks nothing (ADR-236). In memory and in the round's choice of what to pull, no wire, table or entry change, and not a rollback boundary.
- **A member that took a snapshot could keep a collection made of two lives.** When a collection is dropped and made again on one member and its drop tombstone has aged out (`storage.tombstone_retention_secs`, 24 hours by default) before a member still holding the first life takes a snapshot of the collection, the page carried nothing about the drop: the receiver kept the first life and applied the second life's documents into it, for good. The page now carries the sender's incarnation floor, and a receiver whose standing life the drop ended ends it as that drop would, keeping what was written after the drop. Two members that create one name with no drop between them are not affected and nothing is buried. One additive optional field on the snapshot page's collection definition; an older build ignores it. Not Breaking and not a rollback boundary.
- **A member that took a snapshot could write below the floor it had restored, and every peer then dropped the write.** A snapshot stored a collection's creation, its drop tombstones (and the floor restored from them) and an index's drop without moving the receiver's clock, so a receiver whose clock ran behind its sender's stamped its next write below the floor, and every other member judged it history and dropped it, with nothing refused or counted: the client was told the write succeeded and only the member that took it held it. The receiver's clock now moves past what a page restores, once the sender's own coverage names it, and at start it resumes past the highest stamp the stored metadata carries, so a restart soon after a restore does not lose it. Receiver-local, no wire, table or entry change, and not a rollback boundary.
- **A member that dropped an index could rebuild it from a peer's snapshot page.** The page's index loop did not consult the receiver's own index tombstone, as a replicated `CreateIndex` does, so a snapshot (a repair or a catch-up) from a peer that had not yet heard of the drop brought the index back on one member, for good once the peer applied the drop: a unique index then refused inserts the rest of the cluster accepted, and a TTL index expired documents the others kept. A definition made before the receiver's drop is now history on that route too, an unstamped one included; one made after it is still restored. Receiver-local, no wire or table change.
- **Two members that changed one client-supplied vector configuration's width concurrently ended in different states depending on how the change reached a third.** The entry that carries the new width was refused (counted in `kimmy_sync_ddl_refused_total` and skipped) on a member that held a width-8 configuration at a newer stamp than the origin's off, while a snapshot page of the same history was applied, so the member stayed at width 8 until the origin changed the width again, and the definition digest reported the difference. A dated configuration entry that wins on its stamp now applies the change the way a snapshot page does (the configuration off and on again as one change, the stored vectors of the old width kept); a configuration made on this member is refused as before. Receiver-local, no wire or table change, and not a rollback boundary. During a roll, a 0.49.0 member still refuses the entry (counted, skipped, a refusal hint left) and stays at the old width, which the definition digest reports; the entry is not served to it again after the upgrade, so it converges at the next vector change or snapshot page.

## 0.49.0 - 2026-10-14

**Read before upgrading, two things.**

**(a) A collection can now reappear after its drop.** A drop that reaches a member holding writes stamped after it now keeps those writes (ADR-231, extended), where 0.48.x discarded them with the collection and left the members different for good. So when a write stamped after a collection's drop reaches a member that had not heard of the drop, the collection comes back on every member holding **only** the writes stamped after the drop. This is for **collection** drops only: a database's drop still buries a collection created at or before it together with the writes made into it afterwards (ADR-229). **Clock skew can cause it**: a write made earlier in real time by a member whose clock runs ahead counts as "after". The way to avoid it is unchanged: confirm a drop on the members before writing through another one. See `docs/http-api.md`, "A write made after a collection's drop is kept".

**(b) The divergence gauge can read above 0 where it read 0, with a `WARN`.** 0.49.0 adds the **definition digest**, a fourth comparison between members, of what a collection's indexes and vector configuration say. A finding moves the new `kimmy_sync_definition_divergent_collections` and is **also counted in `kimmy_sync_divergent_collections`**, so an alert on the existing gauge can fire where it did not. It is detect-only. **Before acting on a finding, read `docs/operations.md`, "The definition digest": recreating a TTL index at a shorter value deletes the documents older than it on every member, and recreating a unique index files violations for the duplicates that exist.** The first round can show one true positive, an index or vector configuration with no creation stamp that a late drop's sweep leaves (documented there).

**Rolling and rolling back.** Member-at-a-time is safe, and 0.49.0 is **not a rollback boundary**: no `kimmy.format` schema (still 4), `I_EPOCH`, table, backup tag or entry kind changed.
- A 0.48.x member ignores the definition request and is counted `unanswered`, so definitions are compared between two 0.49.0 members only.
- The two optional fields this release adds, `redated` (in a collection's stored metadata) and `redated_from` (on a snapshot page's collection definition), are ignored by 0.48.x. **Rolling back to 0.48.x is safe for the stored data.** The refusal hints are `META` rows 0.48.x never reads.
- **During a roll, old and new members still diverge in the case above** (a drop meeting later writes): the 0.48.x member discards them as it did, and a write an old member has already destroyed is not recovered.
- Two things 0.48.0 cannot do for a store 0.49.0 has worked on. It has **no start-time `reconcile_late_drops`**, so a crash in the middle of a late-drop sweep followed by a 0.48.0 start serves a half-swept life until 0.49.0 runs again. And it does not know where a re-dated life's first kept entry arrived (a 0.48.0 that rewrites the metadata drops the marker), so a change stream opened **without** a resume token on such a collection reads the retained log from the start to find it, the walk round 0500 measured at 62 s on a 1.8-million-row log.

### Added

- **The definition digest.** Two members can hold the same documents and different indexes for good: a member that refused a replicated index lacks it while its peers hold it, and two members that created one name with different filters each keep their own, and nothing compared it. The divergence check now also compares a hash of each collection's index and vector definitions, at the cut the cut digest uses, on every checked contact, between two members that both have it. It is **detect only**: a confirmed finding moves `kimmy_sync_definition_divergent_collections` and `kimmy_sync_divergent_collections`, logs a `WARN` (at most twenty per peer per tick, then a summary), and plans no repair. A member now **remembers what it refused**, in its metadata (a backup carries it), so a difference a refusal explains is counted as `explained` and never as `compared`. New series: `kimmy_sync_definition_divergent_collections` and `kimmy_sync_divergence_definition_probes_total{outcome,reason}` (outcomes `compared`, `explained`, `unanswered`, `deferred`), with the OTLP series and the golden list. **Read before upgrading:** the divergence gauge can read above 0 where it read 0, because it now also counts a definition difference. **A mixed 0.48.0/0.49.0 roll is safe**: a 0.48.0 member ignores the request and is counted `unanswered` for definitions, and is never compared. Not a rollback boundary: optional fields on the two divergence messages that an older member ignores, and rows in the metadata that an older build never reads. What to do with a finding, including that recreating a TTL index at a shorter value deletes documents, is in `docs/operations.md`, "The definition digest".

### Fixed

- **A collection dropped on one member and created again on another before the drop replicated left the members different for good, and the repair never finished.** The second life had applied documents of the first before it learned of the drop, and the drop, judged aimed at a life already over, removed nothing. It now sets the life's incarnation floor at the drop and removes what that life took in of the one before (stamped at or before the drop), on every member that learns of it, by an entry, a snapshot page, a database drop's sweep or a start; a store left with such documents is healed before it serves. This **reverses the residual ADR-229 accepted** for database drops. The indexes and vector configuration of the first life are removed the same way.
- **A write made after a collection's drop, through a member that had not yet applied the drop, was lost on that member and kept on the others, and the members stayed different.** A drop that reaches a member holding the life it is aimed at now removes the records and definitions stamped at or before it and **keeps the later ones**, with the floor at the drop, so every member ends with the same documents and the repair ends (ADR-231, extended). **A collection can therefore reappear after its drop**: when a write stamped after the drop reaches a member that had not heard of it, the collection comes back on every member holding only those writes. Clock skew can cause it: a write made earlier in real time by a member whose clock runs ahead counts as "after". A database's drop is unchanged: a collection created at or before it is buried with the writes made into it afterwards (ADR-229). Receiver-local, no required wire field, table, entry kind or schema change, and not a rollback boundary: a build before it discards the later writes and ignores the two optional fields it adds (`redated` in a collection's stored metadata, `redated_from` on a snapshot page's collection definition). During a roll the old divergence persists between old and new members, and a write an old member has already destroyed cannot be recovered.
- **An index a client was told existed could be swept away with the life before it.** When a collection is dropped on one member and made again on another before the drop replicates, the first life's `create_index X` can reach the second member before its own client creates `X`; that create found the definition standing and answered that it exists, and the first life's drop then removed it (ADR-231), leaving the client without an index and no entry replicating one. A local create of an identical definition over one stamped before the collection's own creation is now a new creation: it takes a fresh stamp and replicates a `CreateIndex`, and the members that hold the definition raise their stamp to it. The answer is the same as before (idempotent when the definition is identical), and an identical create over an index of the collection's own life still does nothing, so a client that creates its indexes on every boot mints no entry. A vector configuration already took a fresh stamp on every local configure and needed no change. The digest also no longer compares a collection that still owes ADR-231's sweep for a drop the cut covers.
- **The cut digest compared a recreated collection or database only after the drop's tombstone was collected.** A drop's tombstone is kept for `storage.tombstone_retention_secs` (24 hours by default), and 0.48.0 deferred a collection as `incarnation` (or `database_tombstone`) for as long as either member held one, so on a cluster that drops and recreates collections most digest outcomes were deferrals and those collections were not compared (round 0510: 81% of outcomes). It now defers only while the drop is above the cut two members share, or while the standing collection is not newer than the drop. No false finding came of the old rule; this restores coverage.

### Security

- **rustls is on 0.23.46, which fixes four advisories** (RUSTSEC-2026-0346, RUSTSEC-2026-0347, RUSTSEC-2026-0348 and RUSTSEC-2026-0349) against 0.23.45: a Brotli certificate decompression that could allocate up to 1 GiB before authentication, an unauthenticated ServerHello that could downgrade later connections to classical key exchange, application data buffered and sent to the outer server after an ECH rejection, and `Debug` output of client session values that exposed TLS secrets. rustls carries the HTTPS listener, the member links and the outbound clients; the change is the lockfile only (no API, wire, store or configuration change), and rolling members one at a time is safe.

## 0.48.0 - 2026-10-13

**Read before upgrading: the divergence gauge can now read above 0 where it read 0, and pages an existing alert.** 0.48.0 adds the **cut digest**, a third comparison between members. It finds a document updated on one member and not on the other, which leaves every document count equal and which no earlier check saw. It is **detect only**: a confirmed finding moves `kimmy_sync_digest_divergent_collections` and `kimmy_sync_divergent_collections`, logs a `WARN`, and plans no repair. Roll the members one at a time. Nothing here is Breaking: the wire gains optional fields that a build before it ignores, two derived tables are added that a build before it ignores, and no `kimmy.format` schema (still 4), redb version, backup tag, snapshot field or entry kind changed, so a member rolls back by starting 0.47.2 on its store.

**The first start of 0.48.0 walks the documents once**, in the same pass that rebuilds the live counts, and **so does the start after any crash or kill of 0.48.x** (and after a clean stop of an older build, and after a start that was stopped before its walk completed). The walk is chunked, each chunk is committed, it honours a stop, and `/readyz` reports `phase: counting` with `done` and `total`. A stop during it resumes on the next start; a crash or a kill during it starts it again from the beginning. On a spinning disk, cold, it ran at about 10 MB/s, so a large store takes minutes. It also fixes a standing defect: the old rebuild ignored a stop and ran in one transaction, so a SIGTERM during a long `counting` phase became a SIGKILL after the stop budget.

### Added

- **The cut digest.** One row per collection, kept in the transaction of every write: the XOR of a hash of each live record's `(_id, stamp)`, the highest record stamp per origin, and the highest stamp of a tombstone no oplog entry stands behind. Two members compare it at a cut, the highest stamp per origin both have processed; what either holds above the cut is left out of both, so a write one member has and the other has not yet received is never a finding. Finding the uncovered keys of a busy collection is one scan of the oplog above the cut, bounded to 200 ms and 8 MiB per request, one probe answered at a time per member. Before a mismatch is reported the member verifies its own row against a walk of the collection and corrects it if it drifted (`kimmy_sync_digest_drift_total`, an `ERROR`). A collection is not compared, and the reason is counted, when a write landed between the plan and the comparison, when the scan spent its budget, or when either side holds a drop tombstone for its id (`deferred{reason="incarnation"}`, until the tombstone ages out). New series: `kimmy_sync_digest_divergent_collections`, `kimmy_sync_divergence_digest_probes_total{outcome,reason}` and `kimmy_sync_digest_drift_total`, with the same series in the OTLP export. What to do with a finding, including when the API cannot tell which member is behind and neither should be wiped, is in `docs/operations.md`, "The cut digest".

### Changed

- **`kimmy_process_resident_peak_bytes`'s `HELP` text says what the gauge is**: the most this process has seen, not a reading that can fall.

### Fixed

- **A stop during the open's rebuild of the live counts was ignored.** The rebuild is now chunked and honours the stop (above).

## 0.47.2 - 2026-10-12

This release fixes `kimmy_process_resident_peak_bytes`, which could fall between two scrapes of a
running node. **Roll the members one at a time. This release is not a rollback boundary:** no
configuration key, table, `kimmy.format` schema (still 4), redb version, backup tag, snapshot field
or entry kind changed, and 0.47.1 opens a store 0.47.2 has run on, so a member rolls back by
starting it on 0.47.1.

### Fixed

- **`kimmy_process_resident_peak_bytes` fell between two scrapes of a running node.** The gauge was
  read from `VmHWM`, which the kernel reports as the larger of its high-water mark and the current
  resident size and updates lazily, so a node whose resident size had just been its maximum could read
  lower a few seconds later (249360384, then 248778752, with no restart). Every reading of `VmHWM`
  and `VmRSS` is now folded into a running maximum for the process, so the gauge never falls within
  one process life, as the documentation says, and is never below `kimmy_process_resident_bytes`.

## 0.47.1 - 2026-10-12

This release fixes two things in the database-drop tombstone of 0.47.0: a `WARN` on every clean
drop, and a change stream opened at the start of a recreated collection that read the whole
retained log. **Roll the members one at a time. This release is not a rollback boundary:** no
configuration key, table, `kimmy.format` schema (still 4), redb version, backup tag, snapshot field
or entry kind changed, and 0.47.0 opens a store 0.47.1 has run on, so a member rolls back by
starting it on 0.47.0. Nothing here changes what a client is sent except that the second fix
answers the opens it used to answer too late.

### Fixed

- **A database drop warned for every collection it buried that held documents.** The sweep that
  buries what a database's drop covers logged `a database drop buried a collection that holds
  documents` at `WARN` for any collection with a live document, so an ordinary clean drop warned on
  every replica, once per collection. It now warns only when a document was written after the drop
  (`a database drop buried a collection that holds documents written after the drop`, with
  `written_after_the_drop`): a write a member that had not yet received the drop answered `200` and
  that the drop then took. A collection whose documents all predate the drop is buried without a
  warning. The look at the documents reads the fixed-width header of at most a thousand records and
  copies nothing, so the warning sees the first thousand documents of the collection by id.
- **A change stream opened at the start on a recreated collection read the whole retained log.**
  Finding where the collection's current life begins walked the arrival index from its start to the
  first entry stamped after the collection's drop, once per stream: on a log of 1.8 million entries
  that was 1.8 million rows and a minute, and a `GET .../watch?from_start=true` on a recreated
  collection answered no events within a client's timeout while the node logged `a change stream took
  over 10 s to find where it starts`. The start of a recreated collection is now found just after its
  drop's entry and reads a few rows however long the log. The events delivered are the same, and a
  resume token issued before a database's drop still resumes. A collection that survived a database's
  drop (created here before the drop reached this member), and one this member holds no creation or
  drop entry for, are placed by the walk as before.

## 0.47.0 - 2026-10-12

This release makes a dropped database stay dropped. `DELETE /v1/db/{db}` used to drop the
collections the member answering it held, and a collection a peer had created and that member had
not yet received brought the database back on every member, with the deleted data in it. The drop
is now a stamped tombstone of the database that replicates, and every member drops what the
database held when it was stamped. That changes what the route means, so this release has **one
Breaking change**, below. **There is no rollback boundary:** no configuration key, table,
`kimmy.format` schema (still 4), redb version, backup tag, snapshot field or entry kind changed, and
0.46.0 applies the new drop as the drop of a collection it never held ([Rolling
back](docs/operations.md)).

**Read before upgrading:**

- **Breaking: after a database drop, recreate the database on the member that dropped it, or wait
  until every member lists it gone.** `DELETE /v1/db/{db}` now also deletes, on every member, the
  collections created before it that the answering member had not received, with their documents.
  A creation on a member that has not received the drop can be stamped before it and is dropped
  with it, with the documents written into it afterwards, and those writes were answered `200`.
  Details in the first entry under Changed.
- **A roll or a rollback must finish within `storage.tombstone_retention_secs` (default 24 h) of
  any database drop made during it.** A member on 0.46.0 keeps a collection the dropper never
  held, and keeps serving it, until it restarts on 0.47.0; it needs the drop's tombstone to then
  bury it, and every member collects that tombstone after the retention. Past it the collection,
  and the database, come back on every member.
- **A `partially_applied` answer from a database drop can carry an empty `dropped` list**: the
  drop's tombstone is its first commit, so the drop is recorded and replicates even when no
  collection has been buried yet.
- **A start buries what a database's drop covers before it serves**, and `/readyz` shows
  `phase: reconciling` while it does (the OpenAPI document lists the phase). A store left by a
  member that applied a drop as a plain collection drop, or that stopped between the tombstone and
  the burials, is finished then. A start that cannot bury for a reason other than a stop fails with
  the cause: run `kimmyd check-store` on the stopped member, and if the store is damaged wipe its
  data directory and let it catch up from its peers.

### Changed

- **Breaking: `DELETE /v1/db/{db}` also deletes, on every member, the collections created
  before it that the member answering it had not received** (ADR-229). The drop is a stamped
  tombstone of the database: on every member, every collection of it created at or before that
  stamp is dropped with its documents, and none can be created at or before it. A collection
  created after it stands. **Recreate a dropped database on the member that dropped it, or wait
  until every member lists it gone**: a member that has not received the drop can stamp a creation
  before it, and that creation is dropped too, with the documents written into it afterwards. The
  same holds for a write acknowledged into such a collection on a member that has not applied the
  drop, and for one on a 0.46.0 member in a roll. Resurrection is no longer possible except for a
  creation concurrent with the drop (within clock skew, replication lag or the time the drop takes
  to bury its collections) and for a member behind longer than the tombstone's retention. The sweep
  logs each collection it buries that held documents (`a database drop buried a collection that
  holds documents`). A member that receives the drop of a very large database converges as fast
  as it did on 0.46.0, and a stop during the sweep is clean.

### Fixed

- **A collection a member never held, with vectors, stopped replication at its first vector
  chunk after its drop** until a snapshot: the drop recorded the collection's tombstone and not
  its shadow's, so the chunk was an entry for an unknown collection (ADR-229).
- **A change stream or the vector cache on a collection buried by a snapshot page or a
  replicated drop with no entry of its own** was never ended, or never forgot the graph; both
  are now told (ADR-229).

## 0.46.0 - 2026-10-11

This is a minor release with no rollback boundary: no configuration key, table,
`kimmy.format` schema (still 4) or redb version (4.3.0) changed, and the wire gained only
optional fields and one list that 0.45.0 skips ([Rolling
back](docs/operations.md)). What is new is that a member that caught up by a
whole-database snapshot gives its peers, and receives, what a snapshot used to leave out, and
serves only the history it actually holds:

- **A snapshot-caught-up member no longer relays a window it cannot serve** (a vector
  configuration, a collection drop, a collection creation), and the snapshot now carries
  **index drops**, **a vector configuration turned off** and **deletes of documents a member
  never held** (ADR-224, 225, 226, 228). New `kimmy_sync_horizon_state_held_total`.
- **A change stream never skips events silently across a collected range or a snapshot's
  hole**: it is refused with `ResumeTokenExpired` instead (ADR-173's addendum).
- **A member could be stuck catching up indefinitely** on a snapshot page that changed a
  client-supplied vector width; it no longer is (ADR-227).
- **`dns:` and `k8s:` seeds resolve with the resolver `dns-srv:` uses**, so a stop does not
  wait for a lookup (ADR-223).

**Read before upgrading** (none is Breaking in the API, wire, disk or configuration sense):

- **A missing `resolv.conf`, or one with no nameserver, is now an error** for `dns:` and
  `k8s:` seeds (ADR-223).
- **A member behind a snapshot-caught-up peer's grant may take a whole snapshot from it**,
  where it was served entries across history the peer did not hold: the peer answers
  `BeyondHorizon`, the member asks its other contacts first, and snapshots only if none can
  serve it, at most one tick late (ADR-224).
- **A retried `disable` of a vector configuration that is already off now writes and
  replicates an entry**, and the entries path is last-writer-wins on the configuration's stamp
  (ADR-226).
- **Change-stream clients resuming across a member that caught up by snapshot may get
  `ResumeTokenExpired` and must re-list** (the refusal is conservative: one maximum per
  origin) (ADR-173's addendum).
- **Holes from snapshots taken on 0.45.0 (or before this release) are not known**, so a member
  that caught up that way serves across history it holds only as state until it is rebuilt from
  a peer.

### Changed

- **A `kimmyd` stopped while a `dns:` or `k8s:` seed is being looked up no longer
  waits for the lookup** (it held the stop for up to the 22 s budget when the name
  server did not answer). These seeds now resolve with the library `dns-srv:`
  already uses, one resolver per lookup, so `/etc/hosts` and `/etc/resolv.conf` are
  read each time and nothing is cached between discovery ticks, as with
  `getaddrinfo`. What differs, so that a seed that resolved still does:
  `resolv.conf` is honoured for its nameservers, `search`/`domain` and `options
  ndots/timeout/attempts/edns0`; **a missing `resolv.conf`, or none with a
  nameserver, is now an error** (it was a resolver on `127.0.0.1`); `nsswitch.conf`
  is not read (the static musl build and so the container never read it; a glibc or
  macOS build loses `mdns`/`sssd`/scoped resolvers); and a seed is given the time `resolv.conf`'s `timeout` and `attempts` allow for the
  names it tries (at least **15 s**) and is then reported and tried again at the next
  tick, where it used to wait on the resolver's own timeouts. Seeds are resolved
  together, so several that do not answer cost one bound in all. No rollback boundary and no configuration
  change. The webhook and embedding-provider lookups still use `getaddrinfo`.
  ADR-223; amends ADR-202.
- New test switch `KIMMY_TEST_DNS_SERVER=<ip>:<port>` (`docs/testing.md`,
  `docs/operations.md`): it reaches `dns:` and `k8s:` seeds, not `dns-srv:`. Never set
  it in a deployment; it logs a `WARN` at start.

### Fixed

- **A change stream resumed across a member that caught up by snapshot could silently miss a
  delete.** A member that took a whole-database snapshot holds the sender's documents but not the
  events inside the span, so a client resuming on it with a token below the span was sent the
  current versions and never the delete of a document the member had not held: its cache stayed
  wrong with nothing to say so. Such a token (bare or vector) is now refused with
  `ResumeTokenExpired`, and the client re-lists, as for any history a member no longer holds. A
  token that covers the span still resumes. **Clients resuming across a snapshot-caught-up member
  may now get `ResumeTokenExpired`;** the refusal is conservative (one maximum per origin). ADR-173's
  addendum amends its "no gap on another member" claim. No API, wire or disk change.

- **A bare-stamp resume token inside a range retention had collected could resume and skip
  events silently after an old entry arrived late.** Such a token (issued before 0.30.0, or
  `start_at` a stamp) was refused when it was older than the oldest entry the oplog retains, and
  an entry stamped before everything retention collected (a delete of a document the member never
  held, by entries) could arrive late and become that oldest entry, lowering the bar; the token
  then resumed with the collected events missing. It is now also refused when retention has
  collected an entry above it, from the recorded per-origin horizon, which a late arrival cannot
  lower. A token above everything collected still resumes. ADR-173's addendum. No rollback
  boundary and no wire or disk change.

- **A delete now reaches a member through a member that never held the document.** A
  member that took a whole-database snapshot recorded nothing for a document it had never
  held and the sender had deleted, so a member that then took *its* snapshot kept the
  document: detected by the count check, never repaired. The snapshot receiver now records
  the tombstone, and a `Delete` entry that arrives for a tombstone it already holds under
  the same stamp is appended to the oplog when it is missing (one extra read, only on that
  path) instead of being taken as already applied. It does not change a member whose pull
  a completed snapshot's grant already covers; the hole (ADR-224, below) is what handles that.
  ADR-228. No rollback boundary: the tombstone is an ordinary one.

- **A member could be stuck catching up indefinitely when a snapshot page changed the width
  of a client-supplied vector configuration, and now it is not.** A member holding a `byo`
  configuration of one width, whose peer turned it off and configured another (the only way to
  change it), refused the snapshot page in every round: the snapshot never completed, the
  catching-up marker stayed set, and the member refused requests until the origin changed the
  width back or the member's store was wiped. A page's dated configuration now applies as the
  off-then-on it stands for, in one transaction, keeping the stored vectors (which the new
  width skips); any other configuration a page carries that this build cannot hold is now
  skipped, logged and counted in `kimmy_sync_ddl_refused_total` like an index it cannot
  build, instead of failing the page. ADR-227. No rollback boundary: a 0.45 receiver still
  refuses the page.

- **A snapshot now carries the indexes the sender has dropped.** A member that took a
  snapshot (or a scoped repair) from a member that had dropped an index kept the index,
  so a unique index the cluster had dropped went on refusing inserts on that one member,
  a TTL index went on expiring documents, and nothing detected it. The page now lists the
  sender's index-drop tombstones; the receiver judges each as a replicated `DropIndex`
  (an index created after the drop is left alone), records it, and serves it onward.
  Together with the entry below about a member that caught up by snapshot (ADR-224), a member behind a snapshot-caught-up peer gets the drop
  too. An older sender writes nothing and an older receiver ignores the list, so a mixed
  cluster keeps the old behaviour until every member has rolled. ADR-225. No rollback boundary.

- **A snapshot now carries a vector configuration that was turned off.** A member that took a
  snapshot (or a scoped repair) from a member that had turned a collection's vector
  configuration off kept it, and went on embedding, refusing chunk writes and answering vector
  search from a configuration the cluster had dropped; nothing detected it. A configuration now
  carries the stamp of its latest change, a page says when it was turned off, and the receiver
  applies the later of its own and the page's. **Two behaviours change with it:** the entries
  path is last-writer-wins on that stamp (two concurrent changes from two members now converge on
  the later one, and a re-served older entry no longer flips a configuration back), and a
  `disable` of a configuration that is already off is now stamped and logged, so a retried
  disable writes (and replicates) where it used to do nothing. An unstamped state written before
  this release counts as older than any stamped change, so a 0.45-era change made after the
  origin's off is lost when a page arrives. Together with the entry below about a member that caught up by snapshot (ADR-224), a member behind a
  snapshot-caught-up peer gets the off too. An older sender writes no stamp and an older receiver
  ignores it. ADR-226. No rollback boundary.

- **A member that caught up by a whole-database snapshot no longer serves a peer a
  window across history it holds only as state.** It held the sender's documents as
  entries and its schema changes, drops and deletes as state only, yet advertised
  the whole span, so a peer behind that span was served the documents without the
  changes beside them, witnessed past them, and never asked again. Seen on a real
  cluster loop, silently, for a vector configuration turned on or off, a collection
  drop, an index drop and a delete the member never held. Now the member records
  what its snapshot raised its servable vector over, and answers a peer whose window
  would begin below it `BeyondHorizon`, which the peer meets by asking its other
  contacts first and taking the snapshot only if none can serve it (at most one tick
  late; at once with no other peer). This closes a vector configuration turned on, a
  collection drop and a collection creation; an index drop, a vector configuration turned
  off and a delete the member never held are closed by the entries above, which make the
  snapshot carry them. New `kimmy_sync_horizon_state_held_total`.
  ADR-224; amends ADR-180. No rollback boundary and no wire change: the record is
  `META` rows (`state_held:<node id>`), which a backup carries, which a restore keeps,
  and which 0.45.0 restores and never reads. **A snapshot taken before this release, or
  on 0.45.0 after rolling back, leaves no record**; rebuild such a member from a peer
  if it matters.

## 0.45.0 - 2026-10-06

This is a minor release with no breaking change and no rollback boundary: no
configuration key, table, `kimmy.format` schema (still 4), redb version (4.3.0)
or wire frame that 0.44.0 cannot read changed, and every answer that differs
from 0.44.0's is a request that was refused before and works now. What is new:

- **A `$lookup` sub-pipeline's `$match` reads the `let` names through `$expr`, and
  a correlated equality is a hash join** (10,000 inputs against 100,000 foreign
  documents: 104 s to 86 ms), with `explain` on `aggregate` to see the plan.
- **A member whose single writer is wedged yields what it owns and says so** in
  `/v1/topology` (`degraded`), and does not take the work back while the writer
  is still held (ADR-220).
- **A restored member reads its lost writes back over its peers' contacts as well
  as its own**, so a filter that drops only what it opens no longer leaves it owing
  the replay (ADR-212's addendum); `kimmy_replay_total` counts it.
- **A `$let` variable the body does not read can no longer fail the expression**
  (ADR-219), and a write a batch or a unique index refuses no longer advances the
  clock.

Rolling back to 0.44.0: nothing to do. A three-member cluster on this build wrote
documents, held a writer wedge, restored a member from a backup (and replayed its
lost writes), and 0.44.0 started on the same data directories and configuration
with no repair and no refusal, held the same counts and replicated writes; 0.45.0
then started on them again and did the same. What 0.44.0 does not know of: the
new optional `replay_from` field on `Vectors` and `writer_wedged` in the facts
block, which it ignores; the `ReplayEntries` and `ReplayAck` frames, which a
member sends only to a peer that asked, and 0.44.0 never asks; `degraded` in
`/v1/topology`, which a client ignores. `explain` on `aggregate` is a `422` on
0.44.0, and a `let` name in a sub-pipeline `$expr` a `400`, as before. A mixed
roll answers by member until every member is rolled.

### Added

- **A `$lookup` sub-pipeline's `$match` can read the `let` names, and a correlated
  equality is a hash join.** `{"$match": {"$expr": {"$eq": ["$order", "$$oid"]}}}`
  now works in a sub-pipeline (it was a `400`), at any depth of the filter and in any
  `$match` of it, and a `$match` whose conjunction holds such an `$eq` (either
  argument first, any expressions) is answered from a table of the foreign
  collection instead of a nested loop: 10,000 inputs against 100,000 foreign
  documents went from 104 s to 86 ms in a release build. The first input document
  is run as the nested loop, anything that would raise falls back to it, and the
  join never answers or fails differently from it. The equality is `$expr`'s `$eq`:
  numbers across types are equal, `null` and a missing field are the same value
  (unlike the `localField` form, where a missing key joins nothing), arrays compare
  whole. Shapes that do not join (`$or`, `$gt`, `$elemMatch`) run as the nested
  loop. A `$$name` as a plain value of a clause is still refused. `explain` reports
  `foreignScanHashJoin`, with the key, the residual clauses and the fallback. No
  action on upgrade; an older member answers `400` during a roll. See
  aggregation.md, "The `let` / `pipeline` form", and ADR-222.
- **`/v1/topology` says when a node cannot serve.** A node's entry gains an
  optional `degraded`: `"writer"` while its single writer is wedged (below) and
  `"runtime"` while its async runtime has stalled. It is advisory (prefer a node
  without it), appears only on a `live` node, and its absence is not a promise of
  health. New series: `kimmy_writer_wedged` and `kimmy_writer_hold_age_seconds`.
  A new test switch, `KIMMY_TEST_HOLD_WRITER=<ms>,<holder>`. See operations.md,
  "A wedged writer", and ADR-220.
- **`aggregate` takes `explain: true` and answers with a plan, running nothing.**
  `{"pipeline": [...], "explain": true}` answers `{"explain": {"executed": false,
  "source": ..., "stages": [...]}}` with no documents and no count: the leading
  `$match`'s access path as `find` would take it (`strategy`, `index`,
  `indexFieldsUsed`, `probes`, without the counts a scan finds), one entry for each
  later stage, a `$lookup`'s strategy, and a `$vectorSearch`'s configuration. It
  needs the access a run needs, `$lookup` collections included. It was a `422`
  (`explain: unknown field`); an older member still answers that during a roll.
  The MCP aggregate tool takes it too. See aggregation.md, "Performance", and
  ADR-221.

### Changed

- **A member whose writer is wedged now yields what it owns, and no peer hands it
  work.** One hold of the single writer that lasts more than 60 seconds used to
  delay every class of owned work (expiry, webhooks, embeddings) on the member and
  be detected by nothing. It is now a bad item for every class that owns work, so
  the member yields them to a peer by the usual rules, and a member that advertises
  it (`writer_wedged`, optional on the wire) is refused as a target for every
  class. Index builds and index drops are never read as a wedge, which is a stated
  gap. An index drop now has a holder of its own, `index_drop`, in
  `kimmy_write_lock_*{holder}` (it was `drop`). `responsive` in a member's block is
  now absent until six ticks have been judged, where it read false. No rollback
  boundary.
- **A restored member now reads its lost writes back over its peers' contacts
  too.** A member restored from a backup asked the peers that hold its later
  writes only on connections it opened, so a firewall that dropped what it opened
  and let in what the peers opened left it owing the replay (serving as
  `unknown`, `owed_replay`) with the writes one hop away. It now asks on the
  contacts its peers open as well. No configuration, and no action on upgrade:
  a 0.44 peer ignores the ask and the member waits as before. Counted on
  `kimmy_replay_total{via,result}`. A member that can dial nobody still cannot
  clear. See operations.md, "Serving as `unknown` because a member owes the
  replay", and ADR-212's addendum. `KIMMY_TEST_REFUSE_DIAL` is a new test switch.
- **A `$let` variable the body does not read can no longer fail the expression.**
  `$let` evaluated every variable before its body, so a guard that kept the body
  from reading a variable did not keep the variable from failing: `{$let: {vars:
  {r: {$divide: [1, "$n"]}}, in: {$cond: [{$eq: ["$n", 0]}, 0, "$$r"]}}}` was a
  `400` over `n: 0` and now answers `0`. A variable is evaluated when the body
  first reads it, once, and a variable nothing reads is not evaluated at all.
  Only requests that failed are affected: an answer that was given is the same.
  When two variables would fail, the error is now the first one read rather than
  the first one written. A `$lookup` `let` still evaluates every variable it
  declares. See aggregation.md, "Variables", and ADR-219.

### Documented

- **When a schema-change confirmation answers `backoff`.** A confirmation that
  arrives during a member's back-off is answered at once, as ADR-191 says; one
  already waiting behind the push that failed is answered `backoff` when that
  push fails, so the answer can take up to the request timeout. See
  operations.md, `kimmy_ddl_confirmations_total`.

### Fixed

- **A write a batch or a unique index refuses no longer advances the clock.**
  A batch insert whose later document collided, or repeated a unique value,
  still ticked the hybrid clock for the documents before it, and an insert, a
  replace or a `find_and_modify` that a unique index refused ticked it too,
  because the refusal was found after the stamp was minted (the two leftovers
  of 0.44.0's entry on writes that find nothing to do). A batch now checks every
  document, in order, against the stored documents, the ids before it and the
  indexes, and mints a stamp for each, in submission order, only once all have
  passed; a single write files its index entries before it mints. Nothing a
  caller sees changes except the clock: the same request fails with the same
  answer. Still leftover: a `multi` update chunk, or a scoped batch, whose
  later document fails (an update operator that cannot apply to it, or a unique
  value) aborts after the documents before it in the same chunk were minted
  for, and so still ticks the clock; the abort writes, logs and publishes
  nothing.

## 0.44.0 - 2026-10-05

This is a minor release with breaking changes. Several requests that used to
answer `200` with a quietly wrong result are now refused with a `400`, and a few
answers that were wrong are now right, so a client that depended on the old
answer sees a change. Read the **Breaking:** entries below before rolling.

Breaking changes in this release:

- An array written inside an expression is evaluated, so a field path in it is the field's value.
- `$inc` and `$mul` keep a 32-bit integer 32-bit, and `PUT` keeps `_id`'s type.
- `modified` counts the documents an update changed, and a document left as it was is not written (and has no change event).
- A `$lookup` joins on every element of an array its key crosses or holds, and its attachments are held to the ceiling.
- A projection through an array keeps the array and every element.
- An update that writes one path twice is a `400` and writes nothing.
- A filter's `$expr` that cannot be evaluated against a document fails the request with a `400` instead of dropping the document.
- A `$regex` pattern, and the patterns of one filter together, have a size limit.
- A regular expression inside `$in`, `$nin` or `$all`, or as the operand of `$ne`, is a `400`.
- An `$elemMatch` inside `$all` is a `400`.
- An empty `$all` is a `400`.

A member that cannot do a class of work (expiry, webhook delivery or
embedding) now hands it to a healthy peer that can, and takes it back after a
quiet spell; it keeps owning the class until every live peer has confirmed, so
the overlap is a duplicate and never a gap (ADR-213). It adds no Breaking
entry: nothing that was accepted is now refused. A webhook subscription taken
over behind a long run of older entries keeps delivering (ADR-218).

Rolling back to 0.43.0: no configuration key was added (every knob of this
release is an environment variable or a constant), no table, `kimmy.format`
schema (still 4) or wire frame changed, so 0.43.0 starts on a 0.44.0 data
directory and its config file without edits. What it loses or ignores:

- `kimmy.replay-floor` gains `owed = <node id>` lines after its two floor
  lines. 0.43.0 reads the floor lines and skips every other key, so it reads
  the same floor. It keeps the file as it is when it does not move the floor,
  so stale `owed` lines can survive a 0.43.0 run; back on 0.44.0 each holds a
  marked member at `503` for `cluster.catch_up_wait_secs`, and is released
  after the dwell if that member never returns.
- A collection owed an embedding scan is marked in the store's metadata table
  (`vector_rescan:<collection id>`). 0.43.0 looks metadata keys up by name and
  never lists them, so it ignores the marks: it does not run those scans, and
  documents the scan would have embedded wait. The marks stay in the store, and
  0.44.0 scans the marked collections at its next start.
- Answers revert to 0.43.0's: the `400`s above answer `200` again, with the
  results described in each entry. A mixed roll answers by member until every
  member is rolled.
- `kimmyd check-store` and `kimmy_store_repairs_total` do not exist in 0.43.0;
  nothing is stored for them.
- Ownership yielding (ADR-213) stores and sends nothing 0.43.0 reads
  differently. `kimmy.last-start` is an advisory file beside `kimmy.last-exit`;
  0.43.0 never opens it, so it is ignored (an interrupted write can leave a
  `kimmy.last-start.tmp.<pid>` that 0.43.0 does not clean up, harmlessly). The
  replication frames gain optional `facts_gen` and `echo` fields, and the facts
  block optional fields for each class's state, cause and responsiveness; the
  frames and the block are decoded leniently, and 0.43.0 skips fields it does
  not know, so a mixed cluster works, with a 0.44.0 member that yields owning
  the class until no 0.43.0 member is live, as an older peer never confirms.
  There is no table or schema change. The webhook fix (ADR-218) changes no wire,
  schema or configuration.

### Added

- **`$vectorSearch`, an aggregation stage.** The first stage of a pipeline can
  run a vector search and hand the hits to the rest of it, so a search can be
  filtered further, joined and grouped inside the database. It takes the fields
  of the `vector_search` endpoint (`query` or `vector`, `k`, `per_document`,
  `filter`), checks the same things and answers the same errors, and each hit
  enters the pipeline as its source document with `_score` and `_chunk` added.
  It needs `read` on the collection, which carries `search`, so a token granted
  only `search` is refused by aggregate's `read` check; `k` bounds what enters
  the pipeline, `aggregate` still has no `explain`, and anywhere but first is a
  `400`. The names other systems use, `queryVector`,
  `numCandidates`, `limit` and `index`, are refused, each naming the spelling to
  use or saying there is no such knob. See Aggregation, Vectors and ADR-216.

- **An `arrayFilters` entry takes `$expr`.** `{"$expr": {"$lt": ["$$line.qty",
  "$$line.min"]}}` selects the elements whose quantity is below their own
  minimum, where an entry could only compare a field with a constant. The
  expression reads the element as `$$<identifier>`, at the entry's top level or
  under `$and`, `$or` and `$nor`, on `update` and `find_and_modify`; a scalar
  element is `$$n` like any other. A field, `$$ROOT` and `$$CURRENT` in it are
  refused, as is an `$expr` that names no identifier or a second one, and an
  element it cannot be evaluated against fails the update, naming the document,
  as a filter's does. No request that works changes. MongoDB refuses `$expr`
  here, so this is an extension and is recorded in the Deviations register. See
  Query language, "Positional updates", and ADR-209.

- **The set operators, `$objectToArray` and `$arrayToObject` in the
  expression language.** `$setUnion`, `$setIntersection`, `$setDifference`,
  `$setEquals`, `$setIsSubset`, `$anyElementTrue` and `$allElementsTrue` read
  each array as the set of its distinct members, where two values are one
  member exactly when `$eq` calls them equal (`1` and `1.0` are one), and a set
  result comes back first-seen: members in the order they first appear,
  arguments left to right. `$objectToArray` turns a document into
  `[{k, v}, ...]` in field order; `$arrayToObject` reads `[[k, v], ...]` or
  `[{k, v}, ...]`, and a repeated key keeps its first place and its last
  value. Null or missing in is null out; a non-array (or, for
  `$objectToArray`, a non-document) is a `400`. A `Decimal128` in a set input
  is a `400` rather than compared, and `$arrayToObject` refuses a mixed form,
  a pair of the wrong shape, a non-string key, and a key holding a NUL, each
  naming the element; any other string is a key, empty, dotted and
  `$`-prefixed ones included, so a document turned into pairs and back is the
  same document. Every one of these names was an unknown operator before, so
  nothing that used to be accepted is refused.
  `$zip` and `$sortArray` stay unknown operators. See aggregation.md, "Sets"
  and "Documents as pairs", and ADR-207.

- **`kimmyd check-store` verifies a stopped member's store against redb's page
  checksums, writing nothing.** A serving node never verifies them: redb checks
  them only in its repair after an unclean stop and in its own integrity check,
  which needs the database to itself, so on a store closed cleanly a flipped bit
  in a page that still decodes was served as data and nothing ever looked. The
  command runs redb's integrity check over the store in the configured data
  directory, through a view that keeps every write redb makes in memory, under
  the store's lock, and prints one JSON line (`verdict`, `detail`,
  `unclean_close`, `rolled_back`, `elapsed_ms`, `bytes_read`) with its log on
  stderr. It exits 0 when the store verifies, 65 when it is damaged, and 1 when
  it could not be checked (a node holds the store, there is no store, a newer
  build wrote it, a read failed, or it was stopped). It needs no serving
  configuration, reads the whole store, and does not read `hnsw/`. See
  operations.md, "Checking a store", and ADR-204. Not a rollback boundary:
  nothing stored changes.

- **A start that repairs the store says whether the repair rolled back the
  latest commit.** redb's repair after an unclean stop discards the latest
  commit when it fails verification, and did so silently. The `WARN` line
  `database repaired after an unclean stop` now carries `rolled_back`, and a
  new counter, `kimmy_store_repairs_total{rolled_back}`, reads 0 or 1 for the
  process. A rollback is the commit the stop interrupted, or damage to it;
  after a clean shutdown it means the store is damaged.

- **A member that cannot do a class of work gives it to a peer that can.** Each
  of expiry, webhook delivery and embedding now beats a heartbeat, and a
  dedicated thread judges those heartbeats and the runtime's own stall probe
  every five seconds. A class that has failed locally in 6 of the last 12 ticks
  (expiry: three passes of five), or has not moved for longer than its own bound, is
  advertised as yielded to a peer that is healthy, responsive and would own the
  work, and the member goes on owning it until every live peer has confirmed.
  It takes the class back after two quiet minutes, doubling that for a class
  that yields again, up to 32 minutes. A provider that hangs or answers 5xx, a
  webhook endpoint that is down and a missing key never make a member yield, a
  paused process or a loaded host reads as nothing, at most one member yields a
  class at a time at a few members, and when two members are stalled in the same
  class none yields it (a fault that follows the data costs one hand-off). A
  start after `storage_failed` or `task_died`, or after an unclean end that the
  disk's free space, a short previous run or an earlier unclean end corroborates,
  begins with every class yielded, so a node in a full-disk restart loop stops
  holding its share. A stuck writer is not detected yet. A member that sends
  nothing is treated as before, so a cluster with 0.43.0 members works, with the
  yielder owning until none is live. A `WARN` names a live peer that has not
  echoed the block only once it has been waited on for a lease, so a current
  peer that confirms within a sync round or two is never named. New series, all
  in Operations:
  `kimmy_owner_class_state`, `kimmy_owner_class_owned`, `kimmy_yielding`,
  `kimmy_yield_transitions_total`, `kimmy_yield_suppressed`,
  `kimmy_yield_observations_total`, `kimmy_yield_evaluator_ticks_total`,
  `kimmy_yield_faults_total`, `kimmy_runtime_responsive`,
  `kimmy_ownership_yield_enabled` and `kimmy_yield_probation`, and the progress
  rows `ttl_expiry` and `yield_evaluator`. `/v1/topology` gives each node
  `yielding` and `classState` as the answering member sees them, and the answer
  `view`. A new advisory file, `kimmy.last-start`, sits beside `kimmy.last-exit`;
  0.43.0 ignores it, as it ignores the new optional fields on the replication
  frames, so a rollback needs no step. See Operations, "A member that yields a
  class of work", the oplog and sync reference, and ADR-213.

- **`KIMMY_OWNERSHIP_YIELD=off` keeps a member from yielding.** Environment
  only, with no configuration key. Off, the member still judges, advertises its
  states, honours its peers' yields and can be a target, and shows
  `suppressed{reason="switched_off"}` while stalled. Unset and `on` leave it
  on; any other value refuses the start, naming the variable.

### Changed

- **Breaking: an array written inside an expression is evaluated, so a field
  path in it is the field's value.** An array nested as one operand, or
  written where a single expression goes, was kept as written: `{"$project":
  {"pair": ["$a", "$b"]}}` answered the two strings, `{"$setUnion": ["$tags",
  ["$extra"]]}` added the string `"$extra"`, and a filter's `{"$expr": {"$in":
  ["$x", ["$a", "$b"]]}}` compared against `"$a"` and `"$b"`, on a `multi`
  update or delete too, all with a `200`. Each element is now an expression,
  read in the same scope (variables of `$map`, `$filter`, `$reduce`, `$let`
  and a `$lookup` `let` included), and the array is the elements' values; a
  missing field is `null` in its place, and an element that cannot be
  evaluated fails the array, which an `$and` or `$or` with a deciding argument
  still answers past. In `$project`, `$addFields`, `$replaceRoot`, `$group`
  keys and accumulators, a filter's `$expr` (on `find`, `count`, `update`,
  `delete`, `find_and_modify`, `$match` and a vector search's `filter`), an
  `arrayFilters` entry's `$expr` and the MCP tools. An `arrayFilters` `$expr`
  that names `$$<identifier>` only inside an array was refused as naming none
  and is now accepted. An array holding only constants answers as before,
  except one holding a document with a `$`-prefixed key: that is now parsed
  as an operator and can be refused (`[{"$gt": 1}]` fails with `$gt takes
  exactly 2 argument(s)`, and `[{"a": 1, "$b": 2}]` is refused as mixing an
  operator with a field), where it was kept as written; write it under
  `$literal`.
  Check stored pipelines and filters before upgrading: one that relied on the
  text now reads the value; write the array as `{"$literal": [...]}` to keep
  the text. See aggregation.md, "Arrays and `$literal`", and ADR-215.

- **Breaking: `$inc` and `$mul` keep a 32-bit integer 32-bit, and `PUT` keeps
  `_id`'s type.** Integer arithmetic answers the narrowest type that holds the
  result: two 32-bit integers stay a 32-bit integer until the result leaves
  its range, then a 64-bit integer; a 64-bit operand gives a 64-bit integer; a
  double gives a double; an absent field starts as a 32-bit `0`. A `PUT` over
  an existing document keeps the `_id` type it was stored with, and one that
  creates a document with `upsert` keeps the body's `_id` when it names the
  same id, else stores a 32-bit integer for a path id that fits one. Before,
  both stored a 64-bit integer, so `$type: "int"` stopped finding the field or
  the `_id`, and `$inc` by `0` or the first identical `PUT` counted in
  `modified`. For callers that read the type, `$type` and the stored type
  answer 32-bit where they answered 64-bit; values are unchanged. See Query
  language, "Integers stay integral".

- **Breaking: `modified` counts the documents an update changed, and a
  document it leaves as it was is not written.** An `update` (single or
  `multi`), a `find_and_modify` or a `PUT .../docs/{id}` whose new document is
  byte for byte the stored one used to write it back anyway and count it, so
  `modified` always equalled `matched`: `{"$set": {"status": "paid"}}` over two
  paid orders answered `{"matched": 2, "modified": 2}`. It now answers
  `{"matched": 2, "modified": 0, "commits": 0}`, and nothing is written for
  such a document: no new stamp (a single-document write reports none, and an
  `if_stamp` that named the document still does), no record or index write,
  **no oplog entry, so no change-stream event, no webhook delivery, nothing
  replicated to other members and no re-embedding**, and a `multi` chunk in
  which nothing changed spends no commit and does not count in `commits`. The
  comparison is of the stored bytes: a value of another type (`1` over
  `1.0`), `-0.0` over `0.0`, or the same fields in another order is a change.
  A replacement through `update` or
  `find_and_modify` now stores `_id` first, as an insert and a `PUT` do, where
  it used to put it last when the replacement left it out; a document an
  earlier such replacement stored with `_id` last counts as changed once, the
  first time it is replaced again. `find_and_modify` gains `modified` (0 or 1)
  and `upserted` beside `matched`, and reports no `stamp` when it changed
  nothing; it returns the document either way. `modified` counts changes to
  documents that were there, so a document an upsert creates is
  `upserted: true` with `modified: 0` on every route. A `partially_applied`
  answer's `applied.matched` also counts the documents of chunks in which
  nothing changed. Check callers that relied on
  `modified == matched`, or on every update producing an event or a new stamp
  ([ADR-208](docs/decisions.md),
  [Query language](docs/query-language.md#modified-counts-changes)).

- **Breaking: a `$lookup` joins on every element of an array its key crosses or
  holds, and its attachments are held to the ceiling.** `localField: "items.sku"`
  over `items: [{sku: "ef-9"}, {sku: "gh-3"}]` attached the product of the first
  line only and answered `200` with nothing said of the second; it now attaches
  both, the union of what each element's key matched. A field that holds an array
  is read as a filter reads it, on both sides: `localField: "productIds"` over
  `productIds: [10, 20]` attached no product, since no `_id` was the list, and now
  attaches the products with `_id` 10 and 20; `tags: ["a", "b"]` finds a foreign
  `tags` of `"a"`, of `["a", "c"]` and of `["a", "b"]`. One level of an array is
  opened, not more. A foreign document met through more than one key is attached
  once, in the foreign collection's scan order, and a path with nothing at it joins
  nothing, as before. The foreign collection is still scanned once, but the
  documents a fan-out needs are held in memory up to the pipeline's 100,000
  document ceiling, and the documents a `$lookup` attaches *in all* are now counted
  against it too, before any is copied: a join of order lines to products
  attaches a product per line, and one that attached more than 100,000 in total
  (it used to be answered, at whatever memory it took) is refused, naming `$lookup`
  and the count. Callers that relied on the first element, or on a list joining
  only as a list, should `$unwind` the array first or match the one element they
  meant, and narrow a join that over-attaches with an earlier `$match`. See
  Aggregation, "$lookup", and ADR-210.

- **Breaking: a projection through an array keeps the array and every
  element.** `{"p._id": 1}` over `p: [{_id: 1, name: "a"}, {_id: 2, name:
  "b"}]` answered `p: {_id: 1}`: the first element alone, turned from an array
  into a document, with a `200`. It now answers `p: [{_id: 1}, {_id: 2}]`. An
  inclusion reduces each element that is a document to the included
  sub-paths, keeps an element holding none of them as `{}`, drops an element
  that is not a document, and recurses into nested arrays; several paths into
  one array (`{"p._id": 1, "p.name": 1}`) fill the same elements. An exclusion
  through an array (`{"p.name": 0}`) removed nothing and now removes the path
  from every element. A numeric segment names a field in each element rather
  than a position, so `{"a.1": 0}` over `a: [1, 2, 3]` no longer leaves
  `[1, null, 3]`, and `{"a.0": 1}` answers `a: []`. The same on `find`,
  `find_and_modify`, the `$project` stage and the MCP `find` and `aggregate`
  tools. A `$project` that also computes a field into the kept array through a
  named segment (`{"p._id": 1, "p.total": …}`) is now a `400`, as the same
  field under `$addFields` already was, where it used to be written into the
  document that stood in for the array; one computed through a numeric segment
  (`"p.0"`) is written by position, as under `$addFields`. Projections that do
  not cross an array are unchanged. See Query language, "Sort and projection",
  and ADR-214.

- **A member that is catching up no longer clears while a member the cluster
  lists live still owes it the replay of its own origin.** It used to clear by
  dominance once that member had been owed for `cluster.catch_up_wait_secs`,
  serving and doing owner work without whatever writes that member held. Past
  that wait it now serves as `unknown`, with owner work off, until that member
  answers or has been gone from the cluster for the dwell; with no time bound.
  `/readyz` says why: beside `catching_up`, `unknown_because`
  (`no_counting_peer` or `owed_replay`) and `owed_members` (the node ids that
  owe the replay), and a gated member's `503` names `owed_members` beside
  `reason`. `kimmy_catching_up{reason="unknown"}` is 1 in both causes, and
  reads `unknown` where it used to read `none`, so the documented alert on
  `unknown` fires for it. A `WARN` names the owing members and their addresses
  on entry and every ten minutes; operations.md, "Serving as `unknown` because
  a member owes the replay", lists what to do. **A marked member can also
  refuse for longer at a start**: for `cluster.catch_up_wait_secs` after its
  first contact it does not clear while an origin its peers' vectors name has
  not been seen, or fewer members than `cluster.expected_members` are live, so
  a cluster that once replaced a member, or an `expected_members` above the
  live count, holds a restored member at `503` for up to that wait; and a
  restart of a member serving as `unknown` because it is owed the replay holds
  it at `503` for the wait again. A deploy roll that waits on `/v1/version`
  waits that much longer for such a member. Not breaking: `/readyz` only gains
  fields, and every added refusal is the existing `503 catching_up` with
  `retry: elsewhere` from a member whose marker is set
  ([ADR-212](docs/decisions.md)).

- **Breaking: an update that writes one path twice is a `400`, and writes
  nothing.** Two writes to the same path, or to a path and a path inside it,
  were applied in the order their keys arrived: `{"$set": {"a": 1}, "$inc":
  {"a": 5}}` on `a: 0` left `6`, and the same operators written the other way
  round left `1`, so the result was decided by the key order of the request
  body, which a client's JSON encoder may not keep. Every such pair is now
  refused at parse, whichever operators carry it (two paths under one operator
  included, and a `$rename`'s source and destination both count), with a
  message naming both and the field they meet at: `$set on "a" conflicts with
  $inc on "a.b": updating the path "a.b" would create a conflict at "a"`.
  Only pairs involving `$setOnInsert` were refused before. Positional paths
  that differ only in their `$[…]` segments are checked against the elements
  they reach in each document, and a document where two of them meet fails
  the request the way a document an operator cannot apply to does, with
  nothing of the update written to it. An index is compared by its value, so
  `a.01` and `a.+1` are `a.1`. An array filter now selects against the
  document as it was before the update: one that read a field another
  operation in the same update writes used to see the new value or the old
  one depending on key order, and now always sees the old. Applies to
  `update`, `find_and_modify` and the MCP `update` tool. Check stored update
  documents before upgrading: one that relied on the last write winning now
  fails; write the one value it meant instead
  ([ADR-205](docs/decisions.md), [Query language](docs/query-language.md#one-write-per-path)).

- **Breaking: a filter's `$expr` that cannot be evaluated against a document
  fails the request with a `400`, instead of dropping the document.** Over
  `{_id: 3, qty: "twelve"}`, `{"$expr": {"$gt": [{"$add": ["$qty", 1]}, 10]}}`
  used to answer `200` without document 3, which could not be told from a
  correct result; it now answers `400 bad_request`: `$expr cannot be evaluated
  for the document with _id 3: $add needs numbers, found a string`. On `find`,
  `count`, `update`, `delete`, `find_and_modify`, a pipeline `$match`
  (leading, later or in a `$lookup` pipeline), a vector search's `filter`, and
  the MCP tools. A write it fails writes nothing; a `multi` write that meets
  it after committing a chunk keeps that chunk and answers
  `500 partially_applied` with it as the cause. A missing field is still null
  and null still propagates, so `{$add: ["$missing", 1]}` is a non-match, not
  an error. A request fails exactly when its answer depends on such a
  document: a clause without `$expr` that excludes it (or an `$or` branch that
  admits it) decides it, wherever the clause is written and whether the
  collection is scanned or an index leaves it out, and inside one `$expr` the
  expression's own `$and` and `$or` follow the same rule, in any order: an
  `$and` with a false argument is false and an `$or` with a true one is true,
  whatever an argument that cannot be evaluated would have said (`$cond`
  evaluates only the branch it takes). That last part also changes an answer
  with no error in it: 0.43.0 read the whole `$expr` as no match as soon as
  any argument failed, so `{"$expr": {"$or": [<bad>, {"$eq": ["$kind",
  "a"]}]}}` left out a document whose `kind` is `"a"`, and now includes it;
  so does `{"$not": [{"$and": [<bad>, false]}]}`. A `multi` `update` or
  `delete` with such a filter now touches documents it used to skip
  ([ADR-211](docs/decisions.md)). `count`, a `sort` and
  `find_and_modify` read every document the other clauses admit; a `find`
  with a `limit` and no `sort`, and a single-document write, stop once they
  have what they return; in an aggregation, `$limit` does not stop the read
  of a leading `$match`. An `arrayFilters` entry's `$expr` under an
  `$elemMatch` fails the update the same way. Check stored filters before
  upgrading: one whose `$expr` met documents of the wrong type now fails
  unless another clause or argument decides them, and one whose `$or` (or
  `$not` of an `$and`) holds an argument that fails on some documents now
  selects documents it did not; guard it with `$type`, `$convert` with
  `onError`, or a clause or argument that decides them
  ([ADR-206](docs/decisions.md),
  [Query language](docs/query-language.md#expr--comparing-fields-of-the-same-document)).
- **An expression's `$and` is false when any argument is false, and its `$or`
  true when any is true, even beside an argument that cannot be evaluated, in
  whatever order they are written.** Both used to evaluate every argument
  first, so in a pipeline stage `{"$and": [{"$isArray": "$tags"}, {"$gt":
  [{"$size": "$tags"}, 2]}]}` failed with a `400` on a document whose `tags`
  is a string, though its first argument already decided it. They now stop
  at the first argument that decides, and fail only when none does, with the
  error of the earliest-written argument that failed; the result is always a
  boolean. On `$project`, `$addFields`, `$replaceRoot`, `$group`, `$filter`'s
  `cond`, `$map`, `$reduce` and a `$lookup`'s `let` values, and in the MCP
  `aggregate` tool; an `arrayFilters` entry's `$expr`, new in this release,
  follows the same rule. No request that answered changes its answer; a request that failed only inside a
  decided argument now answers. To find documents with bad data, ask for them
  (`$type`, `$convert` with `onError`) rather than relying on the `400`. A
  filter's `$expr`, a pipeline `$match`'s included, is covered by the
  Breaking entry above
  ([ADR-211](docs/decisions.md),
  [Aggregation](docs/aggregation.md#behaviours-worth-knowing)).
- **A `$group`'s `$last` fails only when the last document's value cannot be
  evaluated.** It evaluated its expression for every document of a group and
  kept the last, so `{"$last": {"$add": ["$qty", 1]}}` failed with a `400`
  when any document but the last held a string `qty`, though only the last
  value is the answer. An earlier document's failure is now replaced by the
  next document's value. No request that answered changes its answer
  ([ADR-211](docs/decisions.md),
  [Aggregation](docs/aggregation.md#accumulators)).
- **Several bounds on one indexed field read the range of the tightest, in any
  order.** The planner kept the first lower and the first upper bound it met,
  so `{"$and": [{"a": {"$gt": 0}}, {"a": {"$gt": 5}}]}` read the index from 0
  and the same clauses swapped read it from 5. Parsing stores a clause holding
  `$expr` after the others, so a filter could read a wider range than it
  needed with nothing in the request saying so. The planner now keeps the
  highest lower bound and the lowest upper one, which `explain` shows as a
  smaller `indexEntriesRead`. Answers do not
  change; only how much of the index a query reads
  ([Indexes](docs/indexes.md#the-planner)).
- **A `$regex` is compiled once per query, not once per document.** Parsing a
  filter compiled each pattern to check it and threw the result away, and
  matching compiled it again for every document it tested, so a scan paid for
  a compilation per document. The compiled pattern is now kept in the parsed
  filter and every match runs it, on `find`, `count`, `update`, `delete`,
  `find_and_modify`, `$match`, a vector search's `filter`, `arrayFilters` and
  the MCP tools. Matching 10,000 in-memory documents against a
  case-insensitive anchored pattern took about 223 ms in a release build and
  now takes about 0.65 ms; a scan still reads every document, which now
  dominates. Answers do not change
  ([Query language](docs/query-language.md#regex-compatibility)).
- **Breaking: a `$regex` pattern, and the patterns of one filter together,
  have a size limit.** The compiled patterns are now held for the whole
  request, so what they hold is bounded, and a filter past a limit is a `400`
  naming it before any document is read. One pattern may compile to 1 MiB
  (the engine's own default was 10 MiB): `{"$regex": "\\w{209}"}` used to be
  accepted and is now refused, because a Unicode class such as `\w` compiles
  to some 55 KiB and repeating it is what reaches the limit; an ASCII class
  such as `[A-Za-z0-9_]` compiles far smaller. One filter may hold 32 `$regex`
  conditions compiling to 2 MiB together; the stages of a pipeline (its
  `$lookup` sub-pipelines included) count as one filter, and the
  `arrayFilters` of an update or `find_and_modify` as another, apart from its
  query filter. A pattern's lazy DFA cache is capped at 256 KiB per search
  direction. Before this, with the patterns held, a 1.4 KB `$or` of forty
  `\w{209}` clauses held 446 MiB. Measured within the limits, the largest
  filters hold 2 MiB after parsing and up to 17.7 MiB after matching, when
  every pattern fills its caches; that is a measurement, not a bound. Check
  stored filters with many or long Unicode patterns before upgrading; write
  alternatives as one pattern, as in `"^(abc|def)"`
  ([Query language](docs/query-language.md#regex-compatibility)).
- **Breaking: a regular expression inside `$in`, `$nin` or `$all`, or as the
  operand of `$ne`, is a `400`.** These compare values, so a regex among their
  operands was compared as a value: `{"s": {"$in": [{"$regex": "abc"}]}}`
  matched no string, and `$nin` and `$ne` matched every one, with a `200`, and
  over HTTP a regex could only arrive as such a document. A regex literal,
  `{"$regex": ...}` (with or without `$options`) or `{"$regularExpression":
  ...}` there is now refused, naming the operator; write an `$or` of `$regex`
  clauses, or one pattern such as `"^(abc|def)"`, and `{"$not": {"$regex":
  ...}}` in place of `$ne`. Any other document is still compared as a value,
  and `$eq` still compares a regex as one
  ([Query language](docs/query-language.md#comparison),
  [Deviations](docs/deviations.md)).
- **Breaking: an `$elemMatch` inside `$all` is a `400`.** `$all` compares
  values, so `{"items": {"$all": [{"$elemMatch": {"qty": 5}}]}}` compared each
  element with that document and matched nothing, with a `200`. A document
  whose only key is `$elemMatch` in the list is now refused; write an `$and`
  of `$elemMatch` clauses
  ([Query language](docs/query-language.md#array),
  [Deviations](docs/deviations.md)).
- **Breaking: an empty `$all` is a `400`.** `{"tags": {"$all": []}}` matched
  every document whose `tags` holds an array (under `$not`, every one whose
  `tags` does not), with a `200`, so a list a client emptied by mistake reached
  all of them, on a `multi` `update` or `delete` too. It is now refused before
  any document is read, naming the field; send at least one value, or leave
  the condition out ([Query language](docs/query-language.md#array),
  [Deviations](docs/deviations.md)).

- **`$toDecimal` says why it is refused.** It was never an operator, so it was
  refused as an unknown one with a message that pointed at nothing, where
  `$convert` to `decimal` explained itself. It is now refused with the same
  explanation, `unsupported operator "$toDecimal": Decimal128 has no exact key
  encoding in this engine, so the result could be neither indexed nor grouped;
  convert to double or long instead`, still in the `unsupported operator`
  template and still a `400`. Not breaking: only the text changes. See
  aggregation.md, "Type conversion", and ADR-217.

- **A member no longer counts as a candidate for webhooks and embeddings until
  it has heard from it, and a yield is confirmed by the peer that read it.**
  Until a member has received a block from a live peer in its current process
  (every start, a rejoin after its own `Defunct`, and a peer whose blocks never
  decode), it also owns that peer's webhook subscriptions and embedding
  collections, so each is delivered or embedded twice for at most one
  contact; webhook receivers already deduplicate per event, and the provider
  sees the repeated calls. Confirmation moved from the serving side writing a
  frame to the reader echoing the block it holds, and a block no longer replaces
  an older one from the same process. This fixes a member dropping out of its own
  candidate set the moment it set the yield bit, and a yield undone by an
  unrelated block change. A `WARN` names a live peer that has sent no block for
  more than a lease. Nothing is refused that was accepted. See ADR-201's
  amendment and ADR-213.

### Documented

- **The refusals and differences that were ruled to stay are recorded, each
  with the way to write the request that works.** Nothing the server does
  changes for these. Refused, on purpose: the `$` positional operator in an
  update path; a `$push` document with a `$`-prefixed key beside others; an
  unknown key on `$filter`, `$map`, `$reduce`, `$let` and the stage and
  expression operands ADR-129 closed; a `$lookup` that joins on a key and also
  runs a pipeline; and a string value beginning with two dollar signs in a
  `$lookup` sub-pipeline `$match`, where a stored string that begins that way
  is matched through `$expr` and `$literal`. Different, on purpose: `$expr` inside `$elemMatch`;
  null in, null out in the array operators; `$range`'s 64-bit elements;
  missing as null in an expression; and the four `$convert` differences, with
  the accepted date spellings and the double-to-string rendering written out.
  See Deviations and ADR-217.

### Fixed

- **A webhook subscription taken over by another member could stop delivering for good.**
  When a member took over a subscription (a crash-looping node's handover, or any ownership
  move on a busy store), it delivered the first batch and then nothing, with replication
  healthy and its event count flat. The subscription's progress only recorded what it had
  delivered, so the new owner's own origin stayed at zero and each pass re-read the oldest
  256 oplog entries, none of them wanted any more, while the events written since lay beyond
  that window. After each window a pass now carries the progress over every origin the node
  holds, as far as the window went and no further than this node held when it read its
  position, the rule sync already used (ADR-082). The fix adds no redelivery: delivery stays
  at-least-once, and a receiver still deduplicates on `eventId`. See ADR-218.

- **A stored `Decimal128` zero reads as false wherever truth is read.** The
  expression language had no reading of a `Decimal128` and took every one as
  true, so over `{qty: Decimal128("0")}`, `{"$cond": ["$qty", "has stock",
  "empty"]}` answered `"has stock"`, where `qty: 0` answers `"empty"`. A zero,
  of either sign and any exponent (`0`, `-0`, `0.000`, `0E-6176`), is now false
  in `$cond`, `$switch`, `$and`, `$or`, `$not`, `$filter`'s `cond`, `$toBool`
  and `$convert` to `bool`, and a filter's `$expr`, and as the flag `$exists`
  takes; every other `Decimal128`, `NaN` and the infinities included, is true,
  as a double's are. A `find`, `count`, `update` or `delete` whose `$expr`
  tests such a field's truth now leaves those documents out. With a reading
  defined, `$anyElementTrue` and `$allElementsTrue`, new in this release, read
  a `Decimal128` element instead of refusing it; the set operators still
  refuse one, since that refusal is about equality. See aggregation.md,
  "Behaviours worth knowing", and ADR-207's amendment.

- **A write that finds nothing to do no longer advances the clock.** Each minted
  its stamp before looking, so a delete of a missing document or a tombstone, a
  delete a guard declined (a refused expiry) or a stale stamp refused, an insert
  whose `_id` was already live, and a create of a database or collection that
  was already there or was history, ticked the hybrid clock and consumed a stamp
  for a write that was never made, though nothing was committed, logged or
  published. The stamp is now minted once the write is certain, under the
  writer, so these leave the clock, the oplog and the change streams exactly as
  they were. Two leftovers keep their stamp: a batch insert whose later document
  collides still ticks for the documents before it, whose stamps are minted
  before the collision is found, and aborts as it did; and a write a unique
  index refuses is found after its stamp is minted, and still ticks the clock.

- **An expression that binds thousands of variables is parsed and evaluated in
  linear time.** The parser asked whether each `$$name` was bound by scanning
  every name in scope, and evaluation read a `$let`'s variables the same way, so
  a `$let` of 95,000 variables (about 2.3 MB, inside the request body cap), each
  read once, took 6.7 s to parse on a release build and a further 5.8 s to
  evaluate, per document it is evaluated against, synchronously on the worker
  that took the request, where the request timeout cannot interrupt it. The
  parser now asks one hash probe (it takes 17 ms), and a `$let` of more than
  sixteen variables keeps them in name order and bisects. Nothing about what an
  expression means changes; shadowing and scope are as they were
  ([ADR-105](docs/decisions.md)).

- **A marked member whose store takes longer to open than
  `cluster.catch_up_wait_secs` no longer serves `unknown` at its first answer.**
  The wait counted from when the catching-up marker was set, which is before the
  store opens, so a large store whose open outlasted it (120 s by default) answered
  its first request as `unknown` (`no_counting_peer`) without having dialled a
  peer. The wait now counts from the member's first sync tick, the first point at
  which it can ask one; one `INFO`, `the catching-up wait starts`, says when
  ([ADR-212](docs/decisions.md), amending ADR-202). A marked start that opens
  slowly is refused for the wait after that tick, not before it.

- **A restored member no longer stops waiting for the member that holds the
  writes it lost because that member was missing from the live set for a
  moment.** A member whose replay of its own origin was still owed by a member
  the cluster lists live settled the replay, removed `kimmy.replay-floor` and
  cleared its catching-up marker by dominance on the first sync tick on which
  SWIM did not list that member: a network cut of a few seconds, or that
  member's own restart, inside the hold or past it. The member that held the
  lost writes was then never asked again, so the restored member served reads
  without them, with `/readyz` 200 and no header, and ran owner work from that
  copy: a TTL expiry of a document a lost write had updated deletes it
  everywhere. A member now stops being waited on only once it has answered or
  has been gone from the cluster continuously for the dwell, the longer of 600 s
  and `cluster.catch_up_wait_secs`; the floor file records the members that owe
  the replay, so a restart of this member does not forget them
  ([ADR-212](docs/decisions.md)), shipped in 0.43.0.

- **A member serving as `unknown` that finds it has lost writes of its own now
  refuses requests again and closes its change streams.** A proof of loss from
  the replay did not gate a member whose marker was already `restored` and
  whose wait had run out, so it kept serving reads of the lost documents until a
  counting peer was next reached ([ADR-212](docs/decisions.md)), shipped in 0.43.0.

- **One collection's failing embedding provider no longer stops embedding for
  every other collection on the node.** The embedding worker is one task per
  node, and it retried a failed batch in place, every 5 s with no limit, so a
  collection whose provider was down, rate limited, hung or unresolvable halted
  the documents of every other collection, other tenants' included, for as long
  as the failure lasted. The failed batch is now held for its own collection,
  which backs off alone: 5 s, doubling to 300 s, back to 5 s once its provider
  answers. Meanwhile the collection's other batches are not sent, and a scan
  after the held batch goes through embeds what they would have; the worker
  goes on with the others, and a stop no longer waits on a retry delay. **A
  collection that owes such a scan is marked in the store, before the oplog
  position passes the entries it came from**, so the position advances as it
  always does and a restart scans the marked collections, at a cost that grows
  with how many are marked and not with the oplog window. A `WARN` per failed
  attempt names the database and collection, how many documents, the attempt
  number and the delay. A backfill after a configuration change stops at a
  failing batch and finishes the same way. The re-check of a document another
  member wrote no longer stops at its first failing document, so one failing
  collection's deferred documents do not hold up another's, and the worker no
  longer sleeps on a retryable error while preparing an entry. See Vectors,
  "When a provider keeps failing", Operations, and ADR-095's amendment.

- **A start that fails after it opens the store no longer leaves it needing
  repair.** The cluster listener's port in use, or any other failure past the
  open, left redb's recovery-required flag set: a background task that held the
  last reference to the engine ran on into the runtime's shutdown, panicked on a
  timer (`A Tokio 1.x context was found, but it is being shutdown`), and dropped
  the engine while unwinding, where redb skips its close. The next start then
  repaired a store nothing was wrong with, about 0.4 s per GiB on a warm disk
  and minutes on a rotational one with a large store, and recorded the failed
  start as `storage_not_closed`, exit 75. A start that fails after the open now
  closes the store as a stop does: the tasks are told to stop, the store is
  closed to writes, and it is closed on the main thread after the runtime is
  down. It exits 1 with the marker `error` and the next start repairs nothing.
  The supervised tasks are waited for before the runtime is shut down, as at a
  stop, so none polls a timer in a dying runtime. Seen on Linux with a store
  holding some tens of thousands of documents, whose unique-violations backfill
  was mid-step when the start failed. A failed start whose store is held now takes
  its 22 s stop budget from the failure before it gives up and exits 75, or about
  10 s when a write is still open at the writes cap, which runs inside it.

- **A seed resolver that hangs no longer holds the sync loop.** The seeds were
  resolved inside the loop's discovery arm, so DNS that did not answer held every
  sync tick behind it for its own timeout, once per `cluster.discovery_interval_secs`,
  and the early retries of a member that found no peers could run into it four times
  more. The resolution now runs beside the loop, one at a time: the peers last
  resolved are kept until it completes, an answer that comes after the early retries
  gets an early tick of its own and not one a sync interval later, a resolver that
  panics costs one resolution and not discovery, and a resolution still running when
  the next discovery tick comes is said at `WARN` only once it has run for a
  discovery interval or longer, and not stacked on. A stop still waits for a
  `dns:` or `k8s:` lookup that is in flight when it begins, for what is left of
  that lookup (on the static musl release build and the container, at most
  `timeout` in total, as musl asks every nameserver at once and spreads
  `attempts` within that time; on a glibc build, `timeout` × `attempts` × the
  nameservers in resolv.conf) and never past the 22 s stop budget, then exits 0,
  as before; between lookups,
  or with a `dns-srv:` seed, it does not wait.

- **A webhook or embedding host that does not resolve no longer holds a runtime
  worker.** The egress check before each webhook delivery, and the one when an
  embedding provider was built, resolved the host with a blocking `getaddrinfo`
  on the task's worker and outside any timeout. A resolver that stopped answering
  held the worker for its own timeout (thirty seconds and more with search
  domains), once per delivery in turn, since a pass's deliveries share one task;
  an embedding provider whose host did not resolve was never kept, so every retry,
  5 s apart, built it and waited on DNS again. Registering a webhook, configuring
  an embedding provider and a search that embeds its query did the same on the
  request's worker. The lookup now runs on the blocking pool:

  - **a webhook's check and send share the 10 s delivery timeout.** A lookup that
    runs it out fails that delivery, logged as `the host did not resolve within
    the 10 s delivery timeout` and retried under the subscription's backoff, as
    an endpoint that does not answer is. A host that resolves to a refused
    address is refused as before.
  - **building an embedding provider resolves nothing.** It checks the key
    variable and the endpoint's shape, allowlist and literal address; the
    addresses a named host resolves to are checked before each call, under the
    10 s connect timeout. The provider is built once and kept while its host does
    not resolve, and each failed lookup is a retried `connect` failure, now
    counted by `kimmy_embed_failures_total` and
    `kimmy_embed_provider_errors_total{kind="connect"}` as the connect failures
    they are. A host that resolves to a refused address is the permanent refusal
    a build made, logged once and not counted as a failed call.
  - **registering a webhook and configuring a provider** wait on the lookup
    under the request's own deadline, and hold no worker while they do.
  - **the lookups are bounded.** A deadline abandons the wait for a lookup, not
    the lookup, which keeps its blocking thread until the resolver answers. So
    checks of one host share one lookup (its addresses, never a verdict), a
    failed lookup's answer is reused for 5 s, and at most 16 lookups run at
    once, process-wide, for deliveries and provider calls, with **4 more of
    their own for registration and configure time**, so a client registering
    names that never answer cannot take the node's. Past its bound a check
    fails at once (`cannot resolve "…" now: 16 lookups are already waiting on
    the resolver`). A delivery refused that way is retried at the next pass and
    **not counted against its subscription's backoff**; an embedding call, as a
    `connect` failure.
  - **a new error code, `resolver_busy`: `503`, retry `wait`, with
    `Retry-After: 5`, logged at `WARN`.** Registration, configure time and a
    search's query answer it when the host was not looked up because the
    lookups were busy. A host that does not resolve stays a `400` on
    registration and configuration, and a `502 provider_error` on a search.
    Client libraries keep their own code lists and read an unknown code's
    `retry` class meanwhile.
  - **a host that resolves inward even once stops a collection's embedding on
    that member** until it is reconfigured or the node restarts, as a refusal
    at build time did: the check is now before each call. List the host in
    `vector.provider.allowed_hosts` if it is meant, or fix the record.

  The check before the send stays: behind `HTTP_PROXY` or `HTTPS_PROXY` the
  client resolves only the proxy's name, and this check is the only one of the
  target's addresses. A stop no longer waits for the dispatcher or the embedding
  worker to come out of a lookup, but still waits for a lookup in flight when it
  begins, on the blocking pool, as for a `dns:` seed: never past the 22 s stop
  budget.

- **A stored member that returns behind every peer's horizon is marked within a
  fraction of a second, not after a whole sync interval.** It starts unmarked,
  by design, and is marked `snapshot` when its own first pull gets
  `BeyondHorizon`. That pull is its first sync tick, which fires before
  discovery or SWIM has named a peer, so it chose none and the next tick was
  `cluster.sync_interval_secs` (5 s) away: in two of eight returns on a deployed
  cluster, and five of eight in a local lab, the member served its old state for
  4.9 to 5.2 s first. A tick that finds no peers is now tried again after
  250 ms, 500 ms, 1 s and 2 s (and asks the seeds to be resolved again each
  time, when nothing is discovered), and then the member is on its interval; a
  peer first known after the last retry is pulled within one interval, as before. A tick
  with no peers contacts nobody, so this puts no load on a peer; a member whose
  peers are known and down, or that is really alone, behaves as before
  (ADR-202's addendum).

- **A start whose store holds no unique violation since its last retention pass
  no longer commits before the node answers.** The completing pass for the
  unique-violations table (ADR-200) found `through`, the point the table is
  complete through, behind the oplog's tail after almost every restart, because
  it advanced only in a retention pass that removed entries, and its first step
  then committed even when the scan found nothing. That was an fsync on the
  start path, where a real I/O error stops the node before it serves. A scan that
  reaches the end of its range and finds no violation now makes no commit: the
  table is ready in memory, and the next start reads the stretch above `through`
  again, which is a read and no fsync. A scan that finds a violation commits as
  before, and so does a step that stops at its budget. `through` is now moved by
  every retention pass that finds it behind the tail, whether or not the pass
  removed anything, and a pass with nothing written since commits nothing, so
  that rescan is about one pass interval of writes (`storage.gc_interval_secs`,
  600 s by default), plus what an unclean stop leaves.
- **`KIMMY_TEST_FAIL_STORAGE` is armed on the first request the node answers
  200, not before the node serves.** It was armed after the node's tasks were
  spawned and before its router was installed, so the commit one of them made in
  the first milliseconds took the fault, and `KIMMY_TEST_FAIL_STORAGE=sync_data`
  could exit a node with status 70 before it had answered anything, against the
  documented "once the node is serving". It is a test switch and changes nothing
  for a node without it. A test that sets it must now make a request that
  answers 200 (a poll of `/readyz` does), and a name that is not a backend call
  is still said at the start.
- **A start that failed after it opened the store, with a thread still holding
  it, no longer records that it closed the store.** With no engine handed back,
  the stop called the store closed, and its exit marker said `error`; a thread
  holding the engine past the runtime's shutdown left the store open, and the
  next start repaired it under a marker that said otherwise. The stop now reads
  the store's header in that case, and a store still open is recorded as
  `storage_not_closed`, exit 75. The error it prints keeps the start's own error
  under it (a cluster port in use, say), so the cause of the failed start is
  still on stderr. A start that fails after the open now closes the store, so this
  is reached only if a thread still holds it past the stop's budget (see the entry
  on a start that fails after it opens the store).

- **A clustered start that can never write its replay floor is refused before
  the store is opened, and leaves no temporary file.** The floor
  (`kimmy.replay-floor`) is written right after the open, from the position
  the store has then. When its path held something that is not a regular
  file, a directory for one, the start failed only after the open:
  `kimmy.redb` had already been opened and committed to, and the failed write
  left a `kimmy.replay-floor.tmp` beside it. A FIFO there was worse: the start
  hung after the open, ignored `SIGTERM` and needed `SIGKILL`. A start now
  checks, before the open and before it writes the catching-up marker, that
  the path is absent or a regular file (judged on what a symlink points at)
  and that the data directory takes the temporary file the write goes through.
  It exits with the same error class as a marker that cannot be written
  (`the replay floor cannot be written`), with the store neither created nor
  touched; the failed start is recorded in `kimmy.last-exit` where the start
  holds the directory lock. A read-only data directory is refused the same
  way; it used to fail after the open, or start only when a floor file already
  on disk needed no rewrite.
  A write that fails after its temporary file was created, the floor's or the
  marker's, now removes it, and a stale temporary file, or a link planted at
  its name, is removed before the new one is created, so the write can no
  longer be redirected to, or truncate, the link's target.

- **A collection drop no longer holds the single writer while it reads.** The
  drop purger removes what a dropped collection held a thousand rows to a
  commit, and each chunk read its rows' pages inside the hold. On a member
  whose cache was cold (just restarted, or a collection larger than the
  cache) that was a disk read per page under the writer: in a three-member
  teardown of collections of 650,000, 137,000 and 71,000 rows, chunks held it
  for up to 27 s, client writes and replicated applies queued behind them,
  sync ticks overran by up to two minutes, and a change-stream tail saw
  nothing from a peer for ten seconds. A chunk now reads its rows first, in a
  read transaction, and holds the writer only for the deletes and the commit.
  On a local three-member lab with a 5 ms page read, an 8 MiB cache and a
  collection of 100,000 rows dropped under two client writers, the hold went
  from a mean of 626 ms to 8 ms and a client write during it from a median of
  539 ms to 7.6 ms, and the purge took 63.4 s before and 62.8 s after: its
  total time is unchanged,
  since the same pages are read, by the purger alone. A cache that has
  dropped part of what was read ahead leaves the chunk to read the rest in its
  hold, as before. A stop ends the read ahead at once, and does so while a
  request in flight holds the stop in its drain, where the chunk would
  otherwise have taken the writer and read its cold pages in the hold. The
  new test switch `KIMMY_TEST_PAGE_READ_MS` ([docs/testing.md](docs/testing.md)) charges every
  page read a cold disk's cost so a rehearsal can see it.

## 0.43.0 - 2026-09-30

**Roll the members one at a time. This release is not a rollback boundary for
stored data: it changes no stored format that an older build cannot read
(schema 4, redb 4.3.0, the verified-vector epoch 1, all as in 0.42.0), and a
member rolls back by starting 0.42.0 on its data directory. A real rollback was
run: a 0.43.0 member wrote documents, a unique index with a recorded violation,
a TTL collection and stamped `byo` vectors, and 0.42.0 opened that store clean,
served it, wrote to it and stopped clean, as it did on a restored store that
carried the two new marker files. One thing in a configuration does not roll
back: 0.42.0 refuses a config file that sets `cluster.catch_up_wait_secs` or
`cluster.expected_members`, which are new here, because it refuses an unknown
key in `[cluster]` at parse, so remove both before starting an older build (the
`KIMMY_CLUSTER_EXPECTED_MEMBERS` variable is ignored); a member on the defaults
rolls back untouched. What a caller can see change: a member that knows it is
behind (a new or wiped member in a cluster, a store put back by `kimmyd
restore`, one that lost writes it made, one past its peers' retention horizon)
answers `503 catching_up` on every route but `/healthz`, `/readyz`, `/metrics`
and `/v1/topology` (`/v1/version` included, and `/readyz` is `503` too), does no
expiry, embedding or webhook work, and clears when it holds what its peers hold;
the HTTP port is bound before the store opens and answers only `/healthz` and
`/readyz` until the node is up, every other route, `/v1/version` and `/metrics`
included, answering `503 starting`; a filter's unknown `$type` alias or
`$regex` flag, an unusable `$regex` pattern and a non-string `$options` are a
`400` where they matched nothing (breaking), and `{"$type": "number"}` matches
every numeric type; expiry, webhooks and embeddings are owned by members that
can do the work; vector records carry the configuration that made them, so a
reindex its owner left part-way is finished by the member that takes over; and
`GET …/violations` is faster. New metrics report accept errors, the serve-walk
path, the violations table, each member's ownership state and TTL collection
ownership, and the catching-up reason.** The details follow.

### Added

- **`kimmy_accept_errors_total{listener}`** counts the accept errors that were
  a listener's own, on both the `cluster` and the `http` listener; both rising
  together is descriptor exhaustion for the whole process
  ([docs/operations.md](docs/operations.md)). A peer whose connection went away
  before it was accepted is not the listener's error, so it is not counted.
- **`kimmy_sync_serve_walk_path_total{path,walk}`** counts the windows a member
  served by the kind of request (`walk`: `serve`, a peer's pull, or `push`, the
  push a schema change's confirmation makes) and by the path that read them
  (`keys`, `linear`, `fallback_length`, `fallback_missing_body`,
  `fallback_error`;
  [docs/operations.md](docs/operations.md)). A nonzero fallback is a bug or
  damage, and is logged. `KIMMY_TEST_SERVE_WALK_PATH=linear`
  is a test switch that reads every window the old way.
- **`kimmy_violations_table_ready`, `kimmy_violations_backfill_rows_total` and
  `kimmy_violations_walk_path_total{path}`** say whether `GET …/violations`
  reads its own table and which way each call was answered
  ([docs/operations.md](docs/operations.md)).

- **Each member says on the replication contact what it can own, and its peers keep it**
  ([ADR-201](docs/decisions.md)): whether it is catching up, which collections it holds a
  TTL index on, whether expiry or the embedding worker is switched off, and (defined, and
  always false for now) which classes of work it has stopped owning. It rides an optional
  block on `Vectors` and `AskVersions`; an older build ignores it and is treated as
  unknown, and nothing changes on disk, so a mixed cluster behaves as before and a
  rollback is safe. `kimmy_ownership_peers{state}` and `kimmy_yield_unconfirmed_peers{class}`
  show how a member sees its peers ([docs/operations.md](docs/operations.md)). This change
  only carries and keeps the block; who owns what changes with the next change.

- **A member that knows it is behind says so, refuses requests, and does no owner work
  until it has caught up** ([ADR-202](docs/decisions.md)). A member that creates its store
  in a cluster it has seeds for (a new pod, a wiped volume) writes a marker file,
  `kimmy.catching-up`, in its data directory before the store exists. While it is set the
  member answers **`503 catching_up`** (`retry: elsewhere`, a new stable error code) on
  every route but `/healthz`, `/readyz`, `/metrics` and `/v1/topology` (`/v1/version`, a
  login, `/mcp` and a WebSocket upgrade included, so a rolling deploy does not read it as
  up); `/readyz` is `503 catching_up`; every response carries `x-kimmy-catching-up`;
  `/v1/topology` marks it (`catchingUp`); and it does no TTL expiry, embedding or webhook
  delivery, while its peers leave it out of the owners. It clears against a peer that holds
  everything it holds, against its neighbours when every member of a new cluster started
  from nothing, or when the operator deletes the file (read live, no restart). With no peer
  reached that could say whether it is behind for `cluster.catch_up_wait_secs` (120) it
  serves as `unknown`, with owner work still off and a `WARN` every ten minutes.
  `cluster.expected_members` (unset by default; `KIMMY_CLUSTER_EXPECTED_MEMBERS`) holds a new
  cluster's clear back until that many members are reached. An open change stream is closed
  (1001, `catching_up`) when the member starts refusing. A member never counts as a peer to
  itself: a seed that names it by an address it does not bind ends at the handshake, and is
  no failed round. A clustered member with no membership (`cluster.membership = false`) now
  has an embedding owner check, so it rescans its embedded collections once after each
  start, sending the provider only the documents that are stale. A member whose static seeds name only itself is not marked:
  nobody else can hold its data. `kimmy_catching_up{reason}` is one-hot over `none`,
  `seeded_empty`, `restored`, `snapshot` and `unknown`
  ([docs/operations.md](docs/operations.md#a-member-that-is-catching-up)). The marker is a
  file an older build ignores, so a rollback is safe. `kimmyd restore` marks the restored node
  (`restored`), a peer that can only serve a member with a whole-database snapshot marks it
  (`snapshot`), and every clustered start replays the member's own origin against each peer it
  reaches: writes it made and no longer holds (a volume restored from a backup, a crash under
  `coalesced` durability after a peer had pulled an unflushed commit) are found, the member is
  marked `restored`, reads them back, and moves its clock past them. The floor the replay asks
  from is kept in `kimmy.replay-floor` (never older than the oplog retention) until every live member and every peer reached has answered, so a start that
  wrote before it reached a peer does not lose the tail. A node with no peers discards the mark at
  its start.

### Changed

- **A member that restarted reads far less to be served when it holds almost
  everything.** A window for a requester that names what it holds is now read
  from the keys of the arrival index, and a body is read only for an entry that
  is served or withheld, where every body of the range used to be read to reach
  its key. Measured cold on a live member's store over 650k rows the requester
  held: about 15 times fewer bytes (66 MiB against 968 MiB) and 5 times fewer
  reads. On a rotational disk with a fragmented store the wall time improves
  modestly (about 1.4 times: 16.5 s against 24 s), and on SSD-class storage the
  same reads take a second or two. Nothing about which entries are served,
  their order, the window's end or the budget changes, no format changes, and
  the change needs no rollback boundary ([ADR-197](docs/decisions.md)).
- **The HTTP port is bound before the store opens, and answers only its two probes
  until the store is up** ([ADR-198](docs/decisions.md)). `/healthz` is green from
  the bind, through an open of any length, and `/readyz` answers `503` with the
  phase the open is in (`repairing`, `opening`, `migrating`, `verifying`,
  `counting`, `starting`), how long it has lasted and how far through it is. Every
  other route, `/v1/version` and `/metrics` included, answers `503 starting` (a new
  error code, `retry: elsewhere`) until the node is up. **A tool that treated any
  answer from the port as "up" must poll `/readyz`**; one that polls `/v1/version`
  keeps working. A stop during the open is heard, where the process (PID 1 in its
  container) used to wait for the supervisor's kill, and stops the node at a safe
  point or once the open finishes, without serving. A port that cannot be bound or
  a certificate that cannot be read now fails the start before the store is opened,
  before the store is touched. **The documented Kubernetes manifest
  changes**: the startup probe is on `/healthz` (its arithmetic no longer matters),
  and the StatefulSet is `podManagementPolicy: Parallel`, which is immutable on an
  existing one (`kubectl delete statefulset <name> --cascade=orphan`, then apply
  again). No rollback boundary.
- **Breaking: a filter's `$type` alias and `$regex` flag are checked, and an
  unknown one is a `400`.** `{"$type": "boolean"}`, `{"$type": "Int"}` and
  `{"$type": []}` returned `200` with no matches, and `{"$regex": "s",
  "$options": "I"}` compiled the pattern without the flag it did not know;
  each is now refused at parse, naming the offending alias or flag, as an
  unknown numeric code already was. The aliases are the names a stored value
  can report (which include `symbol` and `dbPointer`) and `number`; the flags
  are `i`, `m`, `s` and `x`, wherever they are written, including in a regex
  literal and in a `$options` with no `$regex`. Check a stored filter for
  either before upgrading: one that relied on an unknown alias matching
  nothing now fails. Names are still case-sensitive.
- **Breaking: a `$regex` pattern the engine cannot use, and a non-string
  `$options`, are a `400`.** A pattern with an unclosed group, a backreference
  or a lookahead (which the engine does not support) used to match nothing,
  and an `$options` that was not a string was ignored; each is now refused at
  parse, naming the pattern and the fault. A stored filter that relied on a
  pattern matching nothing now fails.
- **`{"$type": "number"}` matches every numeric type.** It is an alias for
  `double`, `int`, `long` and `decimal`, alone or in an array with other
  aliases and codes, and one level into arrays like any other `$type`.
  Until now it matched nothing. `$convert` does not accept it. The documented
  workaround of listing `int`, `long` and `double` left out `decimal`.

### Fixed

- **A collection's expiry is owned by a member that can expire it.** The owner was the
  rendezvous winner over every live member, so a top-ranked member that did not hold
  the collection's TTL index, or had expiry switched off, owned the collection and
  expired nothing, and no member expired it, with nothing said. The candidates are now
  the members known to hold the index and able to expire, from the block each sends on
  the replication contact ([ADR-201](docs/decisions.md)). A collection no member can
  expire is reported by `kimmy_ttl_collections{state}` (also `owned` and
  `owed_elsewhere`; aggregate with `max`) and a `WARN` naming it, at most once per
  thirty minutes per collection. Only a member that is not itself a candidate can see
  a collection with none, so the unowned states come from a member with expiry off
  (which keeps a check running for this, once a minute) or from one that is catching
  up (its catching-up marker is set, below); a lone member with expiry
  off reports every TTL collection it holds as `unowned_no_holder`. A member that is
  catching up delivers no webhooks and owns no expiry or embedding, its peers
  leave it out of the owners by the bit it sends, and one whose embedding worker is
  off no longer owns embeddings. In a
  cluster, a collection whose embedding ownership moves to a member, or that a member
  owns when it starts, is rescanned there once that has held for thirty seconds, so
  what was deferred before, by the previous owner or by this member before a restart,
  is not lost; the rescan embeds only what is stale or missing, which includes a
  reindex the previous owner left unfinished (below). One member still expires a
  given collection once the blocks have settled; for about one sync interval after a
  TTL index is created, while a member's sync contacts fail and SWIM keeps it up, and
  for every collection past the 256 a block lists, more than one holder may delete the
  same expired document, and the deletes converge. For webhooks and embeddings a
  member that has said nothing (an older version) counts as it did; for expiry it is
  not a candidate, since it is not known to hold the index, so a mixed cluster's newer
  members expire the collection. No stored format changes.

- **A vector reindex that its owner left part-way is finished by the member that
  takes the collection over.** A vector record said which version of its
  document it was made from and nothing about the configuration, so when the
  owner of a collection stopped or left while re-embedding it under a new model,
  width, field list, chunking or prefix, the member that took over read the
  documents it had not reached as current, and they kept the old model's
  vectors, with nothing said. Each record now carries a fingerprint of the
  configuration it was made under, and one made under another configuration is
  stale on every member, so the member taking over re-embeds exactly those
  documents and sends nothing for the ones already done; an owner that restarts
  and replays the change sends only what it had not reached, where it sent the
  whole collection again ([ADR-203](docs/decisions.md)). Records written before
  this release, or by an older member of a mixed cluster, carry no fingerprint
  and are judged as before; the next configuration change's backfill stamps
  them ([docs/operations.md](docs/operations.md)). Vectors a client stores into
  a `byo` collection carry that configuration's fingerprint, so a later switch
  to a server-side provider is finished the same way. A scan now asks before
  each batch whether this member still owns the collection and stops when it
  does not, so a reindex under way when ownership moves is not sent to the
  provider twice (two members that each believe they own it across a partition
  still both scan it), and a member that owns it again at its next check after
  losing it for a moment rescans it and finishes the reindex. A document the new
  configuration's provider refuses as input (`400`, `413`, `422`), when its
  batch, taken apart, stored successes on both sides of it, loses the vectors
  it held from the old configuration, which could never be replaced, with a
  `WARN` naming it; no other failure removes anything. A provider's `408` and
  `425` are now retried like a `429`. The fingerprint covers the whole
  configuration, the provider's `endpoint` and `api_key_env` included, so
  changing either re-embeds the collection. The field is additive: an older
  build reads such a record and ignores it, so a rollback is safe.
- **A node whose open outlasts the liveness probe is no longer killed and begun
  again for ever.** Nothing listened until the open finished, so the documented
  manifest's liveness probe (Kubernetes' defaults, about 30 s) restarted any node
  whose open, or schema 4 migration, took longer, and a migration whose longest index
  outlasted the allowance never finished. The port is now bound first
  ([ADR-198](docs/decisions.md)).
- **`GET …/violations` reads a table of its own records and not the retained
  oplog.** It found a collection's violations by reading the header of every
  retained oplog entry, which reads every page of the oplog through the page
  cache on every call. A table keyed by collection and stamp now holds one empty
  row per violation entry, kept with the entry (written with it, removed with
  it by retention and a rewind), and the route reads only those. A store that
  lacks it, or that a build that does not know it wrote to, completes it in the
  background from the oplog, a bounded stretch at a time outside the writer;
  until then calls walk the oplog as before. An older build reads the same
  store, so a rollback is safe ([ADR-200](docs/decisions.md)).
- **The replication listener no longer spins on an accept error.** When the
  process ran out of file descriptors (`EMFILE`, `ENFILE`) or memory, the
  replication listener's `accept` failed again at once, because the pending
  connection stayed queued, so the loop ran a core at 100% and delayed the work
  that would have freed the descriptors. It now waits after each such error,
  50 ms at first and doubling to at most one second, and starts over once an
  accept succeeds. It logs a `WARN` that names the OS error number, at most once
  every ten seconds while the errors continue. A peer whose connection went away
  before it was accepted is neither waited on nor counted. The HTTP listener
  already waited 50 ms and logged at `ERROR`, and does both as before.
- **The TTL pass no longer holds up the stop signal and other background work.**
  The pass ran on one of the async runtime's workers, and while it walked a TTL
  index's expired range, that worker ran nothing else. On the member that owned
  the TTL collections, the stop signal was measured arriving up to 0.74 s late.
  The pass, the webhook dispatcher's plan, the `unkeyed` and `undecidable`
  counts in index listings, the webhook listing, the match of an `update`,
  `delete` or `find_and_modify` that scans the collection, and vector search's
  exact and keyword scans now run off the worker, as read scans have since
  ADR-153. Nothing they return changes
  ([ADR-199](docs/decisions.md)).

## 0.42.0 - 2026-09-29

**Roll the members one at a time. This release is not a rollback boundary:
it changes no stored format (schema 4, redb 4.3.0, the verified-vector epoch
1, all as in 0.41.1), so 0.41.1 opens a store 0.42.0 has run on, and a member
rolls back by starting it on 0.41.1. `$addToSet` now identifies a member the
way `$group` identifies a bucket, so a caller can see fewer members than
before: `1`, `1.0` and a long `1` are one, every `NaN` is one, `0.0` and
`-0.0` are one, `null` and `undefined` are one, and a string and a symbol of
the same text are one. A `Decimal128` operand to `$addToSet`, which was
refused, is now accepted. The documented alert on
`kimmy_sync_divergence_check_age_seconds` is now drain-aware, so it no longer
pages on a healthy drain (documentation only).** The details follow.

**`$addToSet` now treats values as one member the way `$group` treats them
as one bucket.** Before, it kept every `NaN` it met and kept `1`, `1.0` and
`{"$numberLong": "1"}` as three members, `0.0` and `-0.0` as two, and `null`
and `undefined` as two, and a string and a symbol of the same text as two.
Now each of those is one member, the first seen, and so is every DBPointer.
Two documents with their keys in a different order are still two members,
two `Decimal128`s are one member only with the same bytes, and a
`Decimal128` is never the same member as a number. A value holding a
`Decimal128` anywhere, nested or in an array, is identified by its
rendering, so inside it `1` and `1.0` stay two members, as `$group` keeps
them two buckets. The `$addToSet` update operator takes the same identity
against the elements already stored: it used to drop an add next to a stored
`Decimal128` (`[Decimal128("1")]` plus `5` stayed as it was) and now gives
`[Decimal128("1"), 5]`. A caller that counted on `1` and `1.0` being two
members, or on the number of `NaN`s, sees fewer members. `$pull` and
`$pullAll` are unchanged. An `$addToSet` whose operand holds a `Decimal128`,
which was refused, now succeeds, the `Decimal128` being one member only with
the same bytes; `$min`, `$max`, `$pull` and `$pullAll` still refuse one. See
ADR-186.

The documented alert on `kimmy_sync_divergence_check_age_seconds` no longer
pages on a healthy drain. The divergence check is deferred in every contact
that ends `budget`, so the age climbs for as long as a member is draining a
backlog (71 s on 0.41.1). `docs/operations.md` now says to alert on it above
*k* × `cluster.sync_interval_secs` only while
`kimmy_sync_contacts_total{ended="budget"}` has not risen over the window, or
while `kimmy_sync_failures_total` has, with a PromQL example, and ADR-187
carries the corrected derivation. Documentation only: nothing the server does
has changed.

## 0.41.1 - 2026-09-28

**Roll the members one at a time. This release is not a rollback boundary:
0.41.0 opens a store 0.41.1 has run on, and a member rolls back by starting
it on 0.41.0. `kimmy_replication_lag_seconds` on `/metrics` works again:
0.41.0 always rendered it 0 whatever the lag, so an alert on it could never
fire. A draining, advancing contact resumes at once instead of waiting out
the rest of the sync interval, so a long-quiet member's first write after a
large load elsewhere reaches its peers much sooner. The pull-ceiling `WARN`
gate now reads a pull's own local progress rather than a before/after read
of the whole vector, so it no longer goes silent on a node with concurrent
local activity. The tick-overrun `WARN` now names where the time went —
`serve_ms`, `wait_ms` and `apply_ms`, and the slowest peer. The `apply`
phase no longer counts the moment a multi-thread runtime hands a blocking
closure off to another worker. The new `kimmy_sync_reset_ticks_total`
counts ticks a reset resumed. And a documentation note: an origin this
node has never applied anything from — a member that has never written, or
a new member's first writes — contributes nothing to the lag gauge, not
even the length of a silence.**

### Fixed

- **`kimmy_replication_lag_seconds` on `/metrics` reads the lag again.** In
  0.41.0 the Prometheus `/metrics` page rendered `kimmy_replication_lag_seconds`
  as 0 whatever the lag, so an alert on it could never fire; the OTLP
  bridge's `kimmy.replication.lag` was not affected. 0.41.0 moved the gauge
  to a value computed from each peer's last advertised vector whenever it
  is read, but only the bridge was switched to it — `/metrics` kept reading
  the old pushed field, which nothing writes to any more, so a scrape
  always saw 0. Both now go through one accessor, so what 0.41.0 describes
  for this gauge holds on `/metrics` from this release too.

- **The tick-overrun warning says where the time went.** `a sync tick took
  longer than cluster.sync_interval_secs` carried only how long the tick ran
  and how many peers it had; diagnosing it needed a round sampler. It now
  also carries `serve_ms`, `wait_ms` and `apply_ms` — this tick's pulls
  summed by phase (the peer's walk and the wire; queued for this node's
  single writer; the commits and their fsync) — and `slowest_peer` /
  `slowest_peer_ms`, the contact whose pulls accounted for the most of the
  tick's own length, which is not always the contact with the single
  slowest pull. Nothing about when the warning fires changes.

- **A pull ceiling reached with no real progress could go unwarned on a busy
  node.** In 0.41.0, `outcome.advanced` — what tells a genuinely wedged
  contact (every pull truncated, nothing moving) from one draining
  normally, and what the "pull ceiling reached for this peer this tick
  with no pull moving this node's position" `WARN` is keyed on — compared
  this node's whole witnessed vector before and after the pull; 0.40.2
  keyed the same `WARN` on `applied > 0` alone. On a node with concurrent
  local activity (a client write, a TTL expiry, another origin's confirm
  push), the whole-vector comparison could read `true` from activity the
  pull itself had nothing to do with, so a wedged contact could read as
  advancing and the warning never fire. `outcome.advanced` now reads
  applied entries or schema changes, a resumed span, an accepted partial
  window, or coverage raised for another origin, judged from what the
  pull's own window carried and committed rather than from a before/after
  read of the whole vector — none of which anything outside the pull, or
  already applied within it, can move.

- **`kimmy_sync_pull_seconds{phase="apply"}` no longer counts the runtime
  handoff before it runs.** On a multi-thread runtime, `kimmy_storage`'s
  `blocking()` calls `tokio::task::block_in_place`, which hands this
  worker's queued tasks to another worker before the closure runs, and can
  itself take a moment under real load — longer still if every other
  worker is already blocked and the runtime has to start one. Timed from
  before that handoff, `apply`'s reported duration could include time that
  was neither this batch's own work nor a wait for the writer, misleading
  an operator into reading the apply path itself as slow. The timer now
  starts inside the closure, so a pull's total time growing without a
  matching rise in any of the three named phases is unaccounted-for time
  before the apply, not the apply path itself.

- **A draining, advancing contact resumes at once instead of waiting a full
  `cluster.sync_interval_secs`.** A tick that spends its whole budget still
  draining a backlog — `ContactEnd::Budget` — used to wait out the rest of
  the interval before its next pull, the same as a tick that finished
  cleanly, so a member behind enough to fill every tick's budget advanced
  only once per interval regardless of how much more it could pull right
  away. A contact that ends `Budget` while it applied entries or a schema
  change, resumed a span, accepted a partial window, or raised coverage for
  another origin now resets the sync ticker to fire again at once, and
  carries that peer into the next tick ahead of its own rotation; a contact
  that hits the pull ceiling instead (`ContactEnd::Ceiling`) is never reset
  or carried, whether or not it was advancing, so a peer cannot spin
  another ceiling's worth of pulls back to back on every reset. The tick's
  own length is still bounded by `sync_interval_secs`; only the wait
  between a draining tick and its next one changes. A member catching up
  by snapshot rather than by oplog window is unaffected, and resumes at
  the interval's own cadence as before. The new `kimmy_sync_reset_ticks_total`
  counts how many of a node's ticks were one of these resumptions, and
  each also logs a `DEBUG` line.

## 0.41.0 - 2026-09-28

**Roll the members one at a time. This release is not a rollback boundary: the
schema is still 4 and redb still 4.3, so 0.40.2 opens a store 0.41.0 has run
on, and a member rolls back by starting it on 0.40.2. A quiet member's writes
now reach its peers after a large load elsewhere: an unbounded pull walk of the
oplog outlasted its round and made no progress, tick after tick. The walk now
stops at a budget and answers a partial window, so every pull makes progress —
but both ends of a pull need 0.41.0; an older peer still gets the walk's old 30
s cap. OTLP exports are retried by default, so a collector that is briefly down
loses fewer spans and metrics. `kimmy_replication_lag_seconds` now counts a
peer whose rounds fail, computed when read, so it rises (and an alert on it may
fire) for a peer this node cannot pull from while it holds newer entries, where
it used to read 0. Peer TLS's `close_notify` ends the `peer connection failed`
WARN noise on every replication round; a peer that hangs up mid-handshake now
counts as `reason="unauthenticated"` instead of `io`, so an alert on it may
fire during a rolling restart. `unsupported operator "…"` refusals now quote
the operator and put the reason after it: only the message changes, and the
status, code and retry class are unchanged. `local-embeddings` builds move to
fastembed 7.1, with identical vectors and models.**

### Changed

- **OTLP exports are retried.** OpenTelemetry moves to 0.33 (and
  `tracing-opentelemetry` to 0.34), whose exporter tries an export again when
  it cannot connect or the collector answers 429, 502, 503 or 504: up to three
  more times, with backoff, honouring a `Retry-After` on a 429 or 503. A
  collector that is briefly down now loses fewer spans and metrics. A retry
  starts only while time is left in `telemetry.export_timeout_secs`, but an
  attempt may take all of it, so one export against a slow collector can take
  up to about twice that, on an exporter thread. The span and attribute
  names, and the `kimmy_*` metrics on `/metrics` and on the OTLP bridge, are
  unchanged. What else an operator may notice:
  - **A stop against a collector that refuses connections** now spends about
    1.8 s of the exporters' two seconds retrying, where it failed at once,
    and can log that it exited without the last spans and metrics. The stop
    is still bounded by those two seconds.
  - **Each failed export logs its retries** at `WARN` on the `opentelemetry`
    target (`Export.Failed.*`), and a throttled one at `INFO`.
  - **`OTEL_EXPORTER_OTLP_COMPRESSION` naming a compression this build does
    not have** (`gzip`, say) is warned about and ignored, where it stopped the
    node from starting.
- **`local-embeddings` builds use fastembed 7.1** (from 6.1). The four local
  models, their files and cache paths, their dimensions and their pooling are
  unchanged, and so are the vectors: a batch embedded with each model before
  and after is bit-identical. The build this matters to is one made with the
  `local-embeddings` feature; the default build and the container image do
  not include it. fastembed now also sends `HF_TOKEN`, when it is set, with a
  model download (to an `HF_ENDPOINT` mirror too); before, only the
  `huggingface-cli login` token was used.

### Fixed

- **Each node's telemetry says which process it came from.** Spans and
  metrics now carry `service.instance.id`, a random UUID for each process,
  which changes at every restart. The documentation already said nodes were
  told apart by it, but no node set it, so every member of a deployment
  reported the same resource. When telemetry is configured, the start logs
  `telemetry instance`, with `service_instance_id` and `node`, the node id,
  so one can be found from the other.
- **No more `peer connection failed` on every replication round.** Each
  member logged it at `WARN`, with `reason: "io"` and "peer closed connection
  without sending TLS close_notify", for every sync round a peer pulled from
  it and every schema-change push a peer made to it: about 24 a minute per
  member on an idle three-member cluster, each counted in
  `kimmy_sync_serve_failures_total{reason="io"}`. Nothing had failed: the
  dialling member ended each exchange by dropping its connection without
  TLS's `close_notify`, which the serving member read as an error. A member
  now closes an exchange's connection in order (bounded, half a second), and
  reads a connection that ends between two messages without `close_notify`
  as a close, since members before this one end theirs that way. A
  connection that ends inside a message, or is reset, is still a failure,
  logged and counted as before. What else changes in the count and the log:
  - `reason="io"` no longer counts a peer whose process went away between
    requests, or a pulling peer that gave up at its round's timeout: both
    end between messages.
  - **A peer that hangs up in the middle of the handshake now counts as
    `reason="unauthenticated"`**, with the handshake's `WARN` text, where it
    counted as `io`: a wrong `cluster_secret`, a handshake past its timeout,
    or a member stopping mid-handshake in a rolling restart. An alert on
    `unauthenticated` may now fire during a roll.
  - A peer that completes TLS and hangs up before saying anything is logged
    at `DEBUG` as `peer disconnected`, not counted.
- **`unsupported operator "…"` quotes the operator, and the reason follows
  it.** A partial index's filter refused `$or` as `unsupported operator "$or
  cannot appear in a partialFilterExpression: …"`: a sentence where the
  template, as the query language documents it, puts an operator for a client
  to match or log. It is now `unsupported operator "$or": it cannot appear in
  a partialFilterExpression: …`, and the same holds for the filter's other
  refused operators, an unknown expression operator (`"$toDecimal": not an
  expression operator`) and a system variable (`"$$NOW": …`). Two refusals
  that were never about an operator, a `Decimal128` index key or `_id` and a
  `$dateToString` specifier, are `invalid query: …` instead. Every one is
  still a `400 bad_request`, retry `no`.
- **A quiet member's writes reach its peers after a large load elsewhere.**
  A pull asks a peer for what it lacks from one position, and the peer walks
  its oplog from there, passing over what the puller holds. That walk had no
  bound. After a large load on one member, a pull from a member that had been
  quiet walked the whole load, outlasted the round's 30 s and kept nothing,
  and every later pull did the same. So that member's writes never reached
  its peers: they logged `sync round failed; backing off` with `sync round
  timed out` against it every tick. The walk now stops after 2 s or 65,536
  rows examined, and answers with the entries it found and how far it walked.
  The puller takes that as covered, so every pull makes progress. The
  `merged from peer` line gains `partial`: the contact's pulls that ended at
  the peer's budget. **Both ends of a pull need 0.41.0** for this. A 0.41.0
  member serving an older one ends its walk at 30 s instead, where the older
  one has already given up, and closes the connection quietly. The wire gains
  two fields an older build ignores. No stored format changes, so this is
  not a rollback boundary. A schema change's confirmation push walks with the
  same budget, and a push past it leaves the change to anti-entropy. See
  ADR-194 and [Operations](docs/operations.md).
- **`kimmy_replication_lag_seconds` counts a peer whose rounds fail.** It was
  measured after each successful round, so a peer this node could not pull
  from read as 0 however far behind it was, as it did for minutes on a test
  cluster stuck as the entry above describes. It is now computed when read,
  from each peer's last advertised vector, recorded even when the round then
  failed, against this node's position now. So it grows with the clock while
  entries are missing and clears as soon as they arrive, by any route. A peer
  membership no longer lists as live, one marked down included, stops
  counting. The `HELP` texts of the gauge and of `kimmy_sync_failures_total`
  say so.

## 0.40.2 - 2026-09-27

**Roll the members one at a time. This release is not a rollback boundary:
the schema is still 4 and redb still 4.3, so 0.40.1, 0.40.0 and 0.39.0 open a
store 0.40.2 has run on. A stop no longer logs a panic when a replication
round is mid-apply: the node now waits for its tasks to end before it shuts
its runtime down, within the stop's unchanged bound. Plain HTTP now ends its
drain at the 10 s deadline as TLS does, a listener that cannot accept a
connection logs it on both, and the start that skips the oplog walk adds
`oplog_entries`, what the oplog holds now.**

### Fixed

- **A stop no longer panics when a replication round is mid-apply.** A
  member stopped while one of its tasks was inside a storage step, most often
  a replication round applying a peer's batch, logged `a thread panicked`
  with "A Tokio 1.x context was found, but it is being shutdown", and
  sometimes `sync round failed` with the same text. The stop was otherwise
  correct (exit 0, the store closed), and nothing was lost: the step had
  finished, and the panic ended only a task the stop had already ended. The
  cause: the stop shut the runtime down without waiting for its tasks to
  end, and a task inside a storage step runs on after it until its next
  yield. Now, once the drain ends, the node closes its storage to writes, as
  before, so a loop that commits again and again ends at its next commit;
  then, within what is left of the 10 s it gives a write in progress, it
  waits for its tasks to end: the HTTP connections, the schema-change
  pushers and the background tasks. A background task or pusher still
  running at the end is aborted, as before; an HTTP connection still open
  then is left to the runtime's shutdown, as before. The stop's bound is
  unchanged.
- **Plain HTTP ends its drain as TLS does.** A connection still open at the
  drain's 10 s deadline, a request in flight, a client that sent half its
  headers or stopped reading, an idle HTTP/2 connection, is now closed there.
  Before, plain HTTP's connections ran on until the runtime shut down.
- **A node that cannot accept a connection says so, on TLS too.** When the
  HTTP listener's accept fails, most often because the process is out of
  file descriptors, it logs `could not accept an HTTP connection` at `ERROR`,
  with the error in `error`, at most once a second, and keeps trying. Plain
  HTTP logged this before (as `axum::serve`'s `accept error`); the TLS
  listener never did, and a node out of descriptors refused every new client
  with nothing in its log.
- **The panic line says on which thread, and where.** `a thread panicked`
  now carries `thread`, `thread_id` and `location`.
- **The start that skips the oplog walk says what the oplog holds.**
  `skipped the oplog walk: the version vector is verified` keeps `rows`,
  `logical_bytes` and `walk_ms`, which are what the last walk read (for a
  store verified empty and loaded since, `rows=0`), and adds
  `oplog_entries`, what the oplog holds now.

## 0.40.1 - 2026-09-27

**Roll the members one at a time. This release is not a rollback boundary:
the schema is still 4 and redb still 4.3, so 0.40.0 and 0.39.0 open a store
0.40.1 has run on. It fixes a stop that did not end: a member stopped while
its peers were pulling from it logged `shutdown complete`, went on serving
until the walk ended, was killed at its stop timeout, and left a store the
next start repaired beside a marker that said the stop was clean. Now every
walk of the store ends at the stop, the node closes the store and reads back
that redb recorded the close, and only then logs `shutdown complete`. A stop
that cannot close the store writes the new marker `storage_not_closed` and
exits 75. Give a stop 30 s or more from the signal. `node_stopping`'s message
now says the node "did not complete the request"; its code and retry class
are unchanged.**

### Fixed

- **Walks of the store end at the stop.** A member stopped while its peers
  were pulling from it went on serving until the walk ended; now every walk
  checks the stop on each row it reads. Walks that serve no client (a pull
  served to a peer, retention, TTL expiry, a change stream finding where to
  resume, a replicated index build, the embedding backfill) end at the signal,
  and a client's (a backup, a query, a client's index build, a schema change's
  confirmation) at the drain's deadline, as its request does. A member stopped
  under its peers' pulls now exits at once, with its store closed. A vector
  graph built at the stop is not saved, and no embedding starts once the stop
  has begun. A pull that a stop ends is not a failed round and logs nothing
  above debug. See [ADR-147](docs/decisions.md).
- **`node_stopping`'s message now says the node "did not complete the
  request"**, not that it "did not begin the write": a read the drain's
  deadline ends is answered with it too. The code and `retry: elsewhere` are
  unchanged.
- **A stop now closes the store before it says the node shut down cleanly.**
  Since at least 0.39.0, a node stopped while a peer was pulling from it
  logged `shutdown complete` and wrote the clean-exit marker at once, then
  went on running until the walk serving the pull ended. A supervisor that
  killed it first, at its stop timeout, left a store the next start repaired,
  beside a marker that said the stop was clean. Now the node waits for its
  remaining work until 22 s after the signal, closes the store on its main
  thread, reads back that redb recorded the close, and only then writes
  `shutdown` and logs `shutdown complete`, after `engine closed` with its
  `elapsed_ms`. A stop that cannot close the store logs `exiting without
  closing the storage engine` at `ERROR`, with the reason in `error`, writes
  the new marker `storage_not_closed`, and exits **75**. The next start says
  `the previous shutdown could not close its storage; repairing the database`
  and repairs. A write still in progress at the close's cap, which used to
  leave no marker, now writes this one too. Exported spans and metrics get 2 s
  after the marker, whatever the collector does. **Give a stop 30 s or more
  from the signal**; Docker's and Compose's default of 10 s is too short, and
  both compose files here set `stop_grace_period: 30s`. A build before this
  one reads `storage_not_closed` as an unreadable marker, removes it and
  repairs. See [ADR-147](docs/decisions.md) and
  [operations](docs/operations.md).

## 0.40.0 - 2026-09-26

**Roll the members one at a time. This release is not a rollback boundary:
the schema is still 4 and redb still 4.3, so 0.39.0 opens a store 0.40.0 has
run on, and a member rolls back by starting it on 0.39.0. Releases now ship
`kimmyd` alone: the client libraries and the `kimmy` CLI moved out of this
repository, and the container image is unchanged. A start no longer walks the
whole retained oplog every time. It records that the version vector covers the
oplog, and later starts skip the walk. The first start of 0.40.0 still walks
once, as does the first after a restore; budget a cold walk for it on the
startup probe (about 30 s per GB of oplog read on the lab host). Earlier
releases ignore the new `vector_verified` table and walk at every start, so a
member rolled back walks every time. New gauges: `kimmy_oplog_entries` and
`kimmy_oplog_verified_entries`, `_logical_bytes` and `_walk_seconds`;
`KIMMY_VERIFY_OPLOG_AT_OPEN=1` forces the walk. A change-stream resume on a
member that did not issue the token no longer holds a request worker, is logged
when slow, and finds where to start by stamp, so a client that was caught up no
longer walks the arrival index from its start.**

### Removed

- **The `kimmy` CLI and the client libraries are no longer in this
  repository, and releases no longer ship the CLI.** The Rust, Python and Go
  clients and the CLI moved to their own repositories, frozen: they are not
  updated for server changes, and they will be brought up to date together
  once the server is stable. None is currently distributed. A release now
  attaches `kimmyd` archives and their bills of materials only; the
  `kimmy-cli-<target>` archives and SBOMs are gone, and the Homebrew formula
  went with the CLI. The container image is unchanged. **The HTTP API is the
  interface**; [Clients](docs/clients.md) keeps what a client is expected to
  do, and `clients/conformance/scenarios.json` stays as the protocol's
  contract. The `examples/` directory went with the clients. Fuzzing stays.
  See ADR-193.

### Fixed

- **A restart no longer reads the whole oplog.** Every start walked every
  retained oplog entry to check the version vector. Cold, that took about 30 s
  per GB of oplog read on the lab host, and 16–52 s on the round 0420 members.
  A start now records that the vector is verified, and later starts skip the
  walk. It still runs at the first start of this release, and of a later one
  that raises the schema or `I_EPOCH`, and at the first start after a restore.
  A release before this one reads no record, so after a rollback to 0.39 or
  earlier every start walks, as it always did. Each start logs which it did. New gauges: `kimmy_oplog_entries`,
  and `kimmy_oplog_verified_entries`, `_logical_bytes` and `_walk_seconds`,
  which describe the last walk. `KIMMY_VERIFY_OPLOG_AT_OPEN=1` forces the walk.
  Rolling back is unaffected: 0.34.0–0.35.0 and 0.37.0–0.39.0 keep the vector
  current the same way and ignore the record. [Operations](docs/operations.md#capacity)
  gives the start-time figures, and ADR-173's addendum of 2026-09-26 has the
  argument.
- **A change-stream resume no longer holds a request worker while it finds
  where to start, and a slow one is logged.** Resuming with a token another
  member issued walks this member's arrival index before the upgrade is
  answered. Just after a restart, on a multi-gigabyte store, that took over
  30 s, on an async worker, with nothing logged. The walk now runs off the
  workers, and so do the stream's replay reads after the upgrade. A walk over
  1 s is logged at `info` as `a change stream was slow to find where it
  starts`, and one over 10 s at `warn` as `a change stream took over 10 s to
  find where it starts; a client waiting on its upgrade may have given up`,
  both with `elapsed_ms`, `token_kind` and `rows_examined`. The walk itself
  takes as long as before; see
  [Change streams](docs/change-streams.md#resuming-on-another-member). The
  embedding worker's backfill also no longer lists a collection's documents on
  a worker. ADR-153's addendum of 2026-09-26.
- **A change-stream resume on a member that did not issue the token no longer
  walks the whole retained oplog to find where to start.** The member races a
  seek by stamp against the walk, and the first to finish answers, which costs
  at most about twice the cheaper of the two. A client that was caught up with
  the member reads at most about twice the member's state marks
  (`kimmy_sync_held_marks`), and nothing when there are none. Where the stream
  starts is unchanged. When a slow resume is logged, the line now also carries
  `found_by`. The start-up check that rebuilds the arrival index now covers both
  of its halves; when only the stamp half is short, it is rebuilt without
  moving any position. ADR-173's addendum of 2026-09-26.

## 0.39.0 - 2026-09-26

**Roll the members one at a time. This release is not a rollback boundary:
the store format is unchanged and redb is still 4.3, so 0.38.0 opens a store
0.39.0 has run on, and a member rolls back by starting it on 0.38.0. Give the
process supervisor a stop grace period of 25 s or more: a shutdown now closes
the storage to writes before it records a clean exit, and can take up to about
20 s. Three answers are new: `500 partially_applied` for a request that
committed part of its work, `500 outcome_unknown` for a write that may have
happened, both with the new retry class `verify`, and `503 node_stopping` for a
write refused during a shutdown. Two High fixes: under `coalesced` durability a
write could be acknowledged with no fsync covering it, and a role or user edit
could undo a concurrent edit to the same user, such as re-enabling an account
an administrator had just disabled. `kimmy_sync_ddl_applied_total` no longer
counts changes a member already held, which move to the new
`kimmy_sync_ddl_held_total`; the push answer gains one optional field, so a
cluster confirms throughout a mixed roll.**

### Added

- **A request that was partly applied says so, and says how much.** A request
  that commits in more than one transaction — an `update` or `delete` with
  `multi: true`, and a database drop — and fails after its first commit is
  answered **`500 partially_applied`**, `retry: verify`, with what landed in
  `applied` (`matched`, `modified`, `commits` and `in_doubt`; for a drop,
  `dropped`) and why the rest did not in `cause`. Both are fields beside
  `error`, `message` and `retry`, which are unchanged. It was answered with
  the later failure alone: `503 timeout`, `retry: wait`, "nothing was
  written", over chunks already committed, and a client that retried it
  applied them twice. Over MCP it is a tool result, as `outcome_unknown` is.
  **Never resend a multi-document write automatically.** See
  [a request that was partly applied](docs/http-api.md#a-request-that-was-partly-applied),
  which also gives the marker that makes a `$inc` over many documents safe to
  send again.
- **A write whose outcome is unknown is answered as unknown.** A write whose
  durability step began and then failed may have happened: after a failed
  fsync the pages can survive the repair on the next start, and the write
  replicates. It is now answered **`500 outcome_unknown`**, with the new retry
  class **`retry: verify`**: read the target back before sending it again,
  unless the write is idempotent. It was answered `500 internal`, which read as
  "it failed", and a client that retried a non-idempotent write applied it
  twice. **The set of retry classes is declared open**: a client treats a class
  it does not know as `no`, which all three first-party clients already did.
  Usually the node stops before it can answer (a storage I/O error stops the
  process), and the client sees a dropped connection, which is the same unknown
  outcome. See [retrying after an unknown outcome](docs/clients.md#retrying-after-an-unknown-outcome).
- **`kimmy_storage_cache_bytes`**, **`kimmy_storage_cache_evictions_total`**
  and **`kimmy_storage_cache_reads_total{result}`** report the storage
  engine's page cache, **in a build with the new `storage-cache-metrics`
  feature** (`cargo build -p kimmyd --features storage-cache-metrics`). They
  report what the cache holds now (the read cache and the write buffer
  together, softly bounded by `storage.cache_bytes`), the pages it gave up (to
  make room, or written out early from the write buffer), and its page reads
  served from the cache (`hit`) or the file (`miss`). They are bridged as
  `kimmy.storage.cache.bytes`, `.evictions`, `.reads.hit` and `.reads.miss`.
  The cache is most of a node's resident memory, and it is heap, so the
  kernel's anonymous and file-backed split cannot separate it from other heap
  growth; this gauge can. **Off by default, and off in the release artifacts
  and the Docker image**, because redb keeps the statistics in single global
  counters that every page access updates. Measured end to end, range reads
  served from the cache lose up to 17% of their throughput at 64 concurrent
  clients, and 3–6% at 8. Point reads and writes lose nothing measurable.
  Without the feature the series are absent, not zero. See
  [the page cache's statistics](docs/operations.md#the-page-caches-statistics).
- **`kimmy_sync_serve_failures_total{reason}`** counts the replication
  connections a peer opened to this node that ended in an error on this side,
  by reason: `io`, `timeout`, `malformed`, `local`, `unauthenticated`,
  `fault` and `binding` (bridged as `kimmy.sync.serve_failures.<reason>`).
  The serving side's failures reached only a `WARN` line before; the line now
  also names the reason. A clean close and an unfinished TLS handshake are
  not counted, and `io` is a lower bound for pushers that gave up waiting
  (their own `kimmy_ddl_confirmations_total` is the reliable signal). See
  [the metrics table](docs/operations.md).
- **`kimmy_sync_ddl_held_total{via}`** counts the replicated schema changes a
  window carried that the member already held, entry and all (bridged as
  `kimmy.sync.ddl_held.pull` and `.push`). They are not applied again, and
  appending their entry commits nothing; a kind's own writes are unchanged, so
  a replayed drop of an index already gone still commits its tombstone.
  Windows overlap by design: a pull that read the member's position before a
  push landed, or a third member relaying what the origin pushed. This keeps
  that overlap visible now that a re-delivered index create costs no commit.
  See
  [the metrics table](docs/operations.md).

### Changed

- **The plain HTTP listener's shutdown drain is bounded at 10 seconds**, as the
  TLS listener's always was. From the signal, requests in flight get 10 s to
  finish; then the node stops waiting for them, and the plain listener logs
  `requests still in flight at the drain deadline were cut off` at `WARN`. It
  waited for every request in flight with no limit, so one that never finished
  held the process until its supervisor killed it. At the same deadline a
  request that commits in more than one transaction stops before its next one
  and is answered `partially_applied`.
- **A shutdown closes the storage to writes before it records a clean exit.**
  After the drain, a write that begins is refused with the new code
  **`503 node_stopping`**, `retry: elsewhere`, nothing written, and one in progress is waited for, up to 10 s; the clean-exit
  marker is written only then. Commits waiting on the `coalesced` barrier are
  flushed by the close itself. A write still in progress after that means no
  clean-exit marker, logged `exiting without a clean-exit marker` at `ERROR`,
  exit status **75**, and a next start that reports an unclean shutdown. A shutdown can therefore take up
  to about 20 s: give the supervisor a grace period of 25 s or more. See
  [Operations](docs/operations.md#what-a-shutdown-logs-and-what-a-start-says-about-the-last-one).
- **Once a `multi: true` update or delete, or a database drop, has committed
  its first transaction, the rest wait for the writer with no time limit.**
  They gave up after `server.request_timeout_secs`, as a request that has not
  yet written anything still does. A busy writer no longer splits a request.
- **A member whose `cluster_secret` differs is now logged as an
  authentication failure when it connects.** It hangs up on reading this
  node's proof, which was logged at `debug` as an ordinary disconnect. It is
  now a `WARN` saying the secrets likely differ, counted as
  `unauthenticated`. A replication connection that ends partway through a
  frame's length prefix is now an I/O failure rather than a clean close, and
  a storage error while serving a peer is reported as `local storage`, not as
  a malformed frame.
- **A replicated index create costs its member one commit, not two.** The
  originating entry is now appended in the transaction that builds the index,
  as a restored definition's already was, so the definition and its entry
  commit together or not at all. A schema change whose entry the member
  already holds, byte for byte, no longer commits an append of it; a
  re-delivered index create takes no commit at all, and a kind's own writes
  (a replayed index drop's tombstone) are unchanged. In a burst of 32
  index creates on one member, each other member made 94-111 commits, nearly
  all of them an fsync; about half of those are gone.
- **`kimmy_sync_ddl_applied_total{via}` no longer counts a change the member
  already held.** It counted each re-delivery as applied. It now counts only
  changes applied whose entry the member did not already hold, so it reads
  lower after a burst than it did on 0.38.0: about N per member for N creates,
  summed over both labels. The re-deliveries move to
  `kimmy_sync_ddl_held_total`. Compare the two series summed against 0.38.0's
  `kimmy_sync_ddl_applied_total`, not one against the other.
- **The push answer gains an optional `ddl_held` field.** A member on an
  earlier version omits it, which reads as none held; that member still
  counts them in `ddl`. A mixed cluster confirms throughout a roll.

### Fixed

- **A role edit, or an edit to a user, no longer undoes a concurrent edit to
  the same user.** Each read the user record outside the writer and wrote it
  back whole, so a role's grants changed a moment after an administrator
  disabled a holder re-enabled that account, and two edits to one user each
  undid the other. Each now reads the record in the transaction that writes
  it. **A role delete or grant change is now one transaction** with every
  holder's token bump: a failure part way left some holders with tokens
  carrying the old grants.
- **Turning vectors off with `drop_vectors=true` is one transaction.** The
  configuration change and the vectors' drop were two, and a failure between
  them answered an error for a change that had landed, and skipped its audit
  record. `droppedVectors` now says whether this call dropped them; it echoed
  the query parameter, so a call sent again answered `true` having done
  nothing.
- **A webhook's registration and its starting point are one transaction.** The
  starting point was written after the subscription, and a failure there was
  logged and answered `200`, leaving a subscription that replayed the retained
  history.
- **A database drop no longer removes the database from under a collection
  created while it ran.** Its last step, removing the database row, is now
  decided under the writer and only while the database holds nothing.
- **An MCP tool's error now says whether to retry.** Every error a tool
  returned was a bare JSON-RPC error that dropped the retry class, so an agent
  could not tell "wait and try again" from "try another node" from "stop". The
  error's `data` now carries the REST envelope: `error` (the code), `message`
  and `retry`, plus `retry_after_secs` where REST would send `Retry-After`. **A
  write whose outcome is unknown is no longer a JSON-RPC error at all**: it is a
  tool result with `isError: true`, whose text tells the model to read the
  target back before writing again and whose `structuredContent` is the
  envelope, so the model itself sees it rather than the client alone. See
  [docs/mcp.md](docs/mcp.md#errors).
- **An index create or drop is no longer answered `503 timeout` after it has
  committed.** The request's deadline could pass while the node was waiting for
  its members to confirm the change, and the client was told the request was
  abandoned, although the index existed and replicated. The confirmation now
  waits no longer than the request has left. Members that have not answered
  by then are reported under `confirmation.pending`, as members that answer
  too slowly always were. When the build itself used the whole deadline, as
  on a large collection, the members are reported pending at once, with the
  reason "the request's deadline left no time to wait for an answer", and
  nothing is waited for.
- **A user or role write whose storage failed is answered with the storage
  error's own code.** The user and role stores turned every storage error into
  an authentication failure, answered `500 internal` with `retry: elsewhere`.
  A create, delete or password change whose commit failed after its fsync began
  is now `500 outcome_unknown`, `retry: verify`, as a document write is, and
  every other storage error keeps its code (a write that waited out the
  deadline for the storage writer, for one, is `503 timeout`,
  `retry: wait`).
- **Under `storage.durability = coalesced`, a write could be acknowledged
  durable when no fsync covered it, and lost on a crash.** A commit that
  landed in a narrow window, after the shared flush had synced and before the
  flush recorded what it covered, was counted as covered by it. It returned
  success with nothing having made it durable, so a crash, kill or power loss
  before the next commit's sync lost it. That broke the promise that no class
  loses an acknowledged write (ADR-088). The class has had this since it was
  introduced in 0.12.0. **`durable`, the default, was never affected.** A
  commit's place at the barrier, and what each flush covers, are now both
  decided while the writer is held, so a flush covers exactly the commits that
  landed before it. A failed flush now fails the commits it covered with its
  error, unless a later flush succeeded over them. Before, their committers
  waited forever in any embedding other than `kimmyd`, which stops on the
  error. A leader that panicked no longer leaves every later coalesced commit
  waiting.

## 0.38.0 - 2026-09-25

**Roll the members one at a time. This release is not a rollback boundary:
the store format is unchanged and redb is still 4.3, so 0.37.0 opens a store
0.38.0 has run on, and a member rolls back by starting it on 0.37.0. Index
creates and drops are now confirmed with one push in flight per member, and a
refusal names only the change refused. The push answer gains two optional
fields, which each version reads when the other sends them and does without
when it doesn't, so a cluster confirms throughout a mixed roll. New metrics
count the schema changes a member applied, each confirmation by how it ended,
and the windows pushed for them. The refusal of a damaged commit slot is
reworded, and the operations guide now gives the single-document write cost on
rotational disks.**

### Added

- **`kimmy_sync_ddl_applied_total{via}`** counts the replicated schema
  changes a member applied, `pull` for windows it pulled and `push` for
  windows a peer pushed to confirm an index change (bridged as
  `kimmy.sync.ddl_applied.pull` and `.push`). It counts entries applied, not
  received, and a change already held that a window carries again is counted
  each time. A push carries everything the member lacks from the pusher, so a
  burst of N concurrent index creates on one member can make each peer apply
  up to about N²/2 of them; this is where that shows. See
  [the metrics table](docs/operations.md).
- **`kimmy_ddl_confirmations_total{outcome}`** counts each index create or
  drop's confirmation on each member by how it ended (`confirmed`, `refused`,
  `timeout`, `failed`, `unreached`, `purging`, `stopped_unknown`,
  `other_member`, `task_ended`, `backoff`, `unattributable`, `cancelled`), and
  **`kimmy_ddl_confirm_pushes_total`** the windows pushed for them (bridged
  as `kimmy.ddl.confirmations.<outcome>` and `kimmy.ddl.confirm_pushes`).

### Changed

- **A member is sent one confirmation push at a time** ([ADR-191](docs/decisions.md)).
  Index creates and drops made while a push to a member is in flight ride the
  next push, which carries everything queued. A request whose deadline passes
  still answers `pending`, but its push is no longer cancelled, so the member's
  answer is read. After a push the member took and did not answer, that member
  is not pushed to for `cluster.sync_interval_secs`, doubling to 60 s while it
  keeps not answering, and its confirmations answer `pending` meanwhile; SWIM
  seeing it come back ends that early.
- **A confirmation names the member refused only for the change it refused.**
  It used to name it refused for any refusal in the window it was sent. A
  member on an earlier version cannot say which, and is then named pending,
  not refused, except for a window of one change. Two optional fields are
  added to the push answer; nothing else changes on the wire.

### Fixed

- **A burst of index creates on one member no longer times out every
  confirmation.** Each peer applied up to about N²/2 schema changes for a
  burst of N, holding its writer for the whole burst, and every confirmation
  timed out with a broken pipe on the peer. It now applies each create about
  once.
- **The refusal of a store whose commit slot points past the end of the file
  says the slot is damaged or names such a page.** It said only the second, as
  "its primary commit slot name a root page past the file's end", including
  for a slot whose checksum does not verify, which is what raw byte damage to
  a header usually leaves.

### Documented

- **`docs/operations.md` says what redb 4.3 costs a single-document write on
  a rotational disk, and recommends SSD or NVMe for write-heavy
  single-document workloads.** Since redb 4.2, each durable commit also
  rewrites a few of the storage engine's own pages into the lowest free space
  in the file, usually near its start. A commit that also writes the growing
  tail then spans the whole file, and the fsync pays a full-stroke seek. On a
  rotational disk, the same ~2.5 GB store took +26% on the write hold and
  +33% on the fdatasync per insert against 0.36.0. The lab cluster's 3.5 GB
  members doubled both. SSD and NVMe show no cost. Nothing changes in the
  code: no setting moves those pages. It has been reported upstream.

## 0.37.0 - 2026-09-24

**Roll the members one at a time: nothing on the wire changes, and each
member's store and its lock are its own. This release is a rollback boundary.
A store 0.37.0 has opened records redb 4.3, and 0.36.x refuses it with nothing
written; 0.35.0 and earlier don't check and would open it. So take a backup
before upgrading, and roll a member back only by restoring the backup or by
wiping its data directory and letting it catch up. redb moves from 4.1 to 4.3,
and the node now takes the store's lock itself, before it confirms what the
start-up check read and before anything is written. A store with a damaged
redb header is refused within a second instead of hanging, crashing or running
out of memory. That includes one whose commit slot names a root page past the
end of the file, and one that makes redb panic; both were reported upstream.
Building needs Rust 1.90, and a store on a filesystem with neither byte-range
locks nor `flock` is now refused.**

### Changed

- **redb 4.3** ([ADR-190](docs/decisions.md), addendum). A store this release
  opens records redb 4.3 in `kimmy.format` and `META`, and a 0.36.x build then
  refuses it at start with nothing written. 0.35.0 and earlier don't read
  `kimmy.format` and would open it, so roll back only by restoring a backup
  or, on a cluster member, by wiping the data directory and letting it catch
  up. The file format is unchanged, and redb upgrades nothing when it opens an
  older store.
- **A store is locked by the node before anything is read under the lock or
  written.** redb 4.3 no longer locks the file when it is opened, so the node
  takes the lock itself. A second start on the same data directory, or a
  0.36.x node on the same store, is refused as in use with nothing written.
- **A store on a filesystem with no file locking at all is refused at start.**
  Where byte-range locks are unsupported (`EINVAL`, `ENOTSUP`) the store is
  locked with `flock` instead, as before. Only where `flock` is unsupported
  too does the start now fail, where redb 4.1 opened the store unlocked with a
  warning.
- **Rust 1.90** is the minimum to build, which redb 4.3 requires.

### Fixed

- **A store whose redb header is damaged is refused instead of hanging the
  start.** With both commit slots overwritten, or one byte of the primary slot
  changed, redb 4.1 allocated terabytes and filled them. On macOS the start
  sat at full CPU with memory growing until it was killed; on Linux it
  aborted. Such a store is now refused within a second, with the path and
  "damaged", and neither it nor `kimmy.format` is changed. So is one whose
  commit slot names a root page past the end of the file, which redb 4.3 would
  still read into a buffer of up to 4 GiB first, and one whose commit slot
  names a root of the wrong size inside the file, which makes redb 4.3 panic
  (the panic is logged, then the store refused). See
  [A damaged store](docs/operations.md#a-damaged-store).

## 0.36.0 - 2026-09-24

**Roll the members one at a time. The storage schema stays at 4 and redb at
4.1, and the one wire change, a field added to the sync protocol's `Pushed`
reply, is ignored by an older member. A downgrade to 0.35.0 is not refused,
but rollback protection starts with this release, so read the first entry
before relying on one. Read three more before upgrading: a drop now answers at
its burial, a recreation during the purge that follows is refused with `503
collection_purging`, and a drop and a recreation in one replication window
hold that member's replication back until the purge ends.**

### Changed

- **A build refuses a store a newer build wrote before it writes anything to
  it** ([ADR-190](docs/decisions.md)). Before opening `kimmy.redb` for writing,
  a node reads redb's file header and a new sidecar file, `kimmy.format`, beside
  it. It refuses to start, leaving the database and sidecar unchanged, if any of
  these is newer than the build: the storage schema, the redb major.minor, or
  redb's file format. A newer redb patch alone is not a boundary. Until now a
  build opened the store read-write first, which let redb repair it and commit
  to it, and refused only afterwards. **Protection starts with this release:**
  builds before it don't read `kimmy.format`, so a rollback to 0.35.0 or earlier
  still opens the store read-write before refusing it. Copy `kimmy.format` with
  `kimmy.redb` when you copy a data directory, and restore it rather than delete
  it if it is ever unreadable. [operations.md](docs/operations.md) has the
  rollback rules and the one case the check can't cover.

- **A collection or database drop answers at its burial, as soon as it is
  recorded, and what it held is removed in the background**
  ([ADR-189](docs/decisions.md)). From that answer the collection is gone to
  every client and peer, as it already was while a drop was in progress, and the
  `DELETE` no longer takes as long as the collection is large, so a client
  timeout no longer needs sizing for it. A new background task, the drop purger,
  removes the rows, and `kimmy_task_progress_age_seconds{task="drop_purger"}`
  reports it (alert above 15 s). A scrape config or golden list that enumerates
  series needs the new row, the new `drop_purger` task in
  `kimmy_task_retries_total`, and
  `kimmy_sync_entries_skipped_total{reason="purge_pending"}`.

- **Creating a name again before that removal finishes is refused with `503
  collection_purging`**, with `Retry-After: 5`. So is enabling vectors on a
  collection whose vectors were dropped with `drop_vectors=true`. It used to
  succeed at once, because the drop had already paid. Retry it: the refusal
  writes nothing and moves the removal to the front. A client that treats an
  unknown `503` as retryable already does the right thing.

- **A member applying a peer's re-creation of such a name takes nothing
  stamped after the creation, for any database, from a peer that holds the
  creation, until its own removal is done.** A peer that does not hold it yet
  still serves other origins' changes up to what it advertised, so the delay
  reaches every peer the member pulls from as the creation does. It grows with
  the dropped collection's size. For a drop and a recreation in one
  replication window, the member's replication is held back until the purge
  ends.
  `kimmy_sync_entries_skipped_total{reason="purge_pending"}` counts it, and the
  divergence-check age alert fires while it lasts.

- **The sync protocol's `Pushed` reply gains `purge_pending`.** An older member
  receiving a push never sends it. **An older member pushing ignores it:**
  during a rolling upgrade, a 0.35.0 member that pushes a schema change to an
  upgraded one still stopped at a pending creation reads the reply as a
  confirmation, when the change is not yet applied there. Anti-entropy still
  applies it once the removal is done; only the confirmation is early.

- **A restart no longer finishes an interrupted drop before the node serves.**
  The start names each collection it owes, and the drop purger finishes them
  once the node is up, where the start used to be as long as what the drop had
  left.

- **The retention pass no longer removes what a drop left.** Its log line loses
  the `dropped_rows` field; the drop purger's own lines say what it removed.

- **The start line for a previous exit on an error says so**, at `WARN` with
  the error as its `cause`: `the previous start failed before it served`, or
  `the previous run exited on an error`. It used to read `previous run ended
  cleanly` at `INFO`. A log alert that matched the old line for an error exit
  needs the new one ([ADR-147](docs/decisions.md)).

### Fixed

- **Schema changes and a peer's changes no longer hold an async worker
  thread for as long as they take.** An index build, an index drop, a
  collection or database drop, a collection creation, a vectors change, and the
  apply of a replicated window each ran on the runtime worker that served the
  request or ran the replication round. Every task queued on that worker waited
  as long as the change took, `/metrics` among them. A burst of parallel index
  creates timed out its peers' confirmations, and a replicated drop of 400,000
  documents held a worker for about two minutes. They now run off the worker,
  and a request's wait for the storage writer is still bounded by
  `server.request_timeout_secs` ([ADR-153](docs/decisions.md),
  [ADR-177](docs/decisions.md)).

- **Applying a peer's collection drop no longer stops a member's replication**
  for every database for as long as the removal takes: about two minutes per
  400,000 documents, with nothing counted as a failure. A replicated drop now
  only records the drop ([ADR-189](docs/decisions.md)).

- **The retention pass no longer joins a drop in progress** and logs it as rows
  a drop left behind.

- **A snapshot no longer serves a dropped collection's rows** while they are
  still being removed, nor rows left with no collection and no tombstone at all.

- **A start that fails before it serves no longer erases the record of the
  run before it.** It read the exit marker and deleted it before opening the
  database, so a start refused by an older build, or one that could not bind,
  replaced the evidence that the run before it had been killed: two starts
  later the kill read as a clean end. The marker is now set aside until the
  start is serving, a failed start carries what it inherited into its own
  marker, and the next start reports both. A start killed before it served
  now reads as an unclean end. The marker is written atomically
  ([ADR-147](docs/decisions.md)).

- **A second `kimmyd` started on a data directory a running node uses no
  longer disturbs that node's exit marker.** It used to set the marker aside,
  fail at the database lock, and write a failed start of its own, so the
  running node's next crash was reported as "the previous start failed". A
  node now holds its data directory with an exclusive lock while it runs. A
  second start exits with `data directory … is in use by another kimmyd` and
  changes nothing ([ADR-147](docs/decisions.md)).

## 0.35.0 - 2026-09-24

**Nothing on the wire, on disk or in configuration changes, and a downgrade
to 0.34.x is not refused. Read two things before upgrading: a node now stops
itself on a storage I/O error, and three metrics change what they read.**
- **A storage I/O error stops the node, with status 70**
  ([ADR-188](docs/decisions.md)), where it used to keep running and fail
  every request. Restart it the way you already restart a node since 0.34.0;
  compose and Kubernetes both do it on any non-zero exit. The next start
  repairs the database file, at about 0.4 s per GiB, and serves. **On a disk
  that stays full the node restart-loops**, paced by your restart policy's
  backoff: alert on restarts, and on the `storage_failed` exit marker the
  next start reports at `WARN`.
- **`kimmy_task_progress_age_seconds{task}` is new.** It is the series to
  alert on for every gauge a background task sets. The thresholds, derived
  from each task's own timings, are in [operations.md](docs/operations.md).
- **`kimmy_sync_divergence_check_age_seconds` is no longer 0 before the first
  check** on a clustered node. A rule that treats 0 as "never checked" needs
  changing.
- **`kimmy_webhook_subscriptions` has a third state, `unreadable`.** A scrape
  config or golden list that enumerates series needs it, and the new age
  series too.
- **The Python client requires Python 3.10 or later**, and an application
  using it should upgrade anyio to 4.14.2 or later (see Security). The server
  is unaffected.

### Added

- **`kimmy_task_progress_age_seconds{task}`** (`kimmy.task.progress_age.<task>`
  on the OTLP bridge): seconds since each background writer last completed its
  work, for `replication`, `stall_probe`, `webhook_dispatcher` and
  `embedding_worker` ([ADR-187](docs/decisions.md)). Before a writer's first
  completion it reads the time since the process started, never 0, so a
  writer that has never run, has died, is stuck or keeps retrying reads old.
  Alert on it, and read the gauges its age bounds (replication lag, divergent
  collections, runtime stall, webhook backlog, the embedding counters) only
  while it is fresh: [operations.md](docs/operations.md) has the table, with
  each writer's threshold derived from its own timings.
  A writer the node does not run has no row. A scrape config or a golden list
  that enumerates series needs the new name.

### Changed

- **A node whose storage hits an I/O error now stops itself, with status 70,
  and the next start repairs the database and serves.** It used to keep
  running and answer every later request with an error, because redb refuses
  every read and write after the first failed disk call, while `/healthz` went
  on reading green. It now logs `the storage engine hit an I/O error` at
  `ERROR`, writes the exit marker as `storage_failed`, and exits, and `/readyz`
  answers 503 until it does. On a disk that stays full this is a restart loop,
  on purpose ([ADR-188](docs/decisions.md)). A start that repairs a file after
  an unclean stop now says so, and how long it took: about 0.4 s per GiB.
  The exit comes within 5 s even when the log cannot be written, as when
  whatever reads the node's stdout has stalled; the same holds for a task
  death's exit.

- **`kimmy_sync_divergence_check_age_seconds` is no longer 0 before the first
  check** on a node with clustering on. It reads the time since the process
  started, so it can no longer be mistaken for a check that ran a moment ago
  ([ADR-187](docs/decisions.md)). A rule or dashboard that reads 0 there as
  "never checked" should read the `ran` counter instead. With clustering off
  it still reads 0, so alert on it only where
  `kimmy_task_progress_age_seconds` has a `replication` row.
- **`kimmy_webhook_subscriptions` is counted from the registry at each scrape,
  and it counts a record the dispatcher cannot load** (one missing a field) as
  `active`. It used to be set by the dispatcher, which skipped such a record.
  A record that does not decode at all is counted under a new third state,
  `unreadable` (`kimmy.webhook.subscriptions.unreadable` on the OTLP bridge),
  rather than failing the scrape. If the registry itself cannot be read, the
  scrape fails instead of reporting 0 ([ADR-187](docs/decisions.md)).
- **`kimmy_cluster_members` is counted from the member set at each scrape.**
  It was written by the webhook dispatcher's loop, so it froze or read 0
  whenever that loop stopped, whatever membership was doing. What it reads is
  unchanged.
- **The Python client requires Python 3.10 or later** (`requires-python =
  ">=3.10"`). Python 3.9 reached end of life in October 2025, and the
  releases that fix the advisories under Security below require 3.10, so the
  client's lock could not fix them while it still declared 3.9. The server is
  unaffected.

### Fixed

- **A webhook registry record that does not decode no longer stops delivery
  for the subscriptions stored after it.** The dispatcher's load stopped
  reading at the first such record and delivered nothing past it, silently.
  It now skips that record with a warning naming its key, and every other
  subscription is delivered. The scrape counts it under `unreadable`
  ([ADR-187](docs/decisions.md)).

- **A clustered node no longer grows its memory by one entry per membership
  timer.** The supervisor added in 0.34.0 ([ADR-184](docs/decisions.md))
  recorded a task's name every time it supervised one, and the membership
  layer supervises one short task per scheduled timer. On a three-member
  cluster at the default gossip settings each member ran about seven timers a
  second, so the list grew by about 600,000 entries, roughly 10 MB, a day, for
  as long as the process ran, and up to twice that in reserved capacity. Each
  name is now recorded once, when it is first supervised. A single node, which
  runs no membership, was not affected.

### Security

- **The Python client's lock is on fixed releases of anyio and pytest**:
  anyio 4.14.2 (GHSA-82r6-8w77-94w6, critical, and GHSA-5p39-cfhj-2xmp) and
  pytest 9.1.1 (GHSA-6w46-j5rx-g56g). The lock governs the client's own
  development and test environment. **anyio also reaches an application at
  run time**, through `httpx`, and the client does not pin it, so an
  application's own resolver or lock decides the version: upgrade anyio to
  4.14.2 or later there. pytest is only in the client's `dev` extra. The
  server uses neither.

## 0.34.1 - 2026-09-23

**A patch, and nothing in the server's behaviour changes.** It updates two
dependencies and gives the OpenAPI document the licence the rest of the
documentation already carries. Nothing on the wire, in configuration, on disk
or in packaging changes.

### Changed

- **`docs/openapi.yaml` declares Apache-2.0**, the licence
  [LICENSING.md](LICENSING.md) gives documentation, examples and the
  conformance suite. It previously declared none, so a client generated from
  the document had no licence to state.
- **The MCP server builds against `rmcp` 3.4.0, and the CLI against `clap`
  4.6.7.** `rmcp` 3.4.0 renames the type describing the server to its clients
  (`ServerInfo` is now a deprecated alias of `ServerConfig`); the MCP server
  uses the new name. The tools and resources it exposes, and what it reports
  about itself, are unchanged.

## 0.34.0 - 2026-09-22

**Upgrading rebuilds every partial index at startup, and a downgrade is
refused.** This release moves the storage schema to 4
([ADR-183](docs/decisions.md)).
- **Before upgrading on Kubernetes, give the first start time to finish.**
  Nothing listens until the open completes, so under the manifest in
  [operations.md](docs/operations.md), whose liveness probe allows about 30
  seconds, a longer open is killed and started again. The rebuild resumes
  from the last finished index, so an index that takes longer than the probe
  allows never finishes: the node restarts for ever while looking as if it is
  progressing. Add a `startupProbe`, or raise the liveness allowance, to at
  least twice the expected open: about 46 seconds per 10 million entries in
  the retained oplog (the writes of `storage.oplog_retention_secs`, 24 hours
  by default), plus 8 µs per document per partial index. For example, 10
  million retained entries and one partial index over 10 million documents is
  46 s + 80 s = about 2 minutes, so twice is 252 s: allow 5, with
  `failureThreshold: 30`.
- **Startup.** The first start rebuilds each partial index before the node
  serves anything, logging the whole job up front: indexes, documents, an
  estimate, and the free space the largest needs. Measured on the development
  machine, a partial index over 10 million documents added about 73 seconds
  to that start (7.3 µs per document per partial index measured there; the
  estimate the node prints uses 8, and the cost per document grows with the
  store, so treat it as a bound rather than a rate. It is measured up to ten
  million documents per index and extrapolated above that, which is where a
  probe budget most needs the headroom).
- **The upgrade refuses if this build cannot read a stored partial filter.** It
  names every such index — database, collection, index and the reason — and
  changes nothing: the on-disk version is left as it was and no index entries
  are cleared. Below schema 4 the previous build still opens the directory, so
  the index can be dropped there; if the refusal happens while resuming an
  interrupted migration the version is already 4, which neither build will open,
  and the message says so. This can only happen for a filter an
  earlier build accepted and this one does not, such as one holding a
  `Decimal128`. **Below schema 4**, to proceed: start the directory with the
  previous build, drop
  each index named, recreating it with a filter this build accepts, then upgrade
  again. In a cluster one drop on any member replicates to all.
- **Disk.** Have free space of at least the largest partial index's size
  (about 80 bytes per entry) plus about 2 GiB.
- **Downgrade.** An older build refuses a schema 4 database rather than open
  it and corrupt its partial indexes.
  - To roll back **one member**, wipe its data directory, start the older
    build, and **keep clients off it until it has caught up from its peers**.
    Until then it answers reads from a store that starts empty, so a document
    it has not pulled yet reads as not found rather than as an error, and
    nothing reports that it is behind: `/readyz` does not, and
    `kimmy_replication_lag_seconds` reads 0 from a fresh start. So it is
    returned to service by hand, once its document counts match a member
    that stayed up.
  - To roll back **the whole cluster**, restore a backup taken before the
    upgrade.

### Added

- **`kimmy_ttl_skipped_filter_total`** (`kimmy.ttl.skipped_filter` on the OTLP
  bridge) counts expiry candidates a TTL index held that its partial filter did
  not select when the delete re-read the document, and which were therefore not
  deleted ([ADR-181](docs/decisions.md)). Its rate is how often expiry was
  deleting documents it should not have. It should fall to near zero once
  partial-index membership is corrected. A scrape config or a golden list that
  enumerates series needs the new name.
- **`kimmy_sync_ddl_relogged_total`** (`kimmy.sync.ddl_relogged` on the OTLP
  bridge) counts schema changes a snapshot restore appended to this node's
  oplog so that it can serve them onward ([ADR-180](docs/decisions.md)). Not
  an error: it reads 0 on a member that never caught up by snapshot, and a
  rise is the fix below doing its job. A scrape config or a golden list that
  enumerates series needs the new name.

- **`kimmy_index_undecidable_total`** (`kimmy.index.undecidable` on the OTLP
  bridge) counts documents an index holds because its partial filter could not
  decide them ([ADR-185](docs/decisions.md)). **Expected, not a fault**: it
  rises whenever a document holding a `Decimal128` at a filtered path is
  written, needs no action, and is logged at debug rather than warning. It is a
  **separate series** from `kimmy_index_unkeyed_total`, which counts documents
  an index could not key at all — that one is worth an alert, and keeping them
  apart is what stops this one diluting it. A scrape config or a golden list
  that enumerates series needs the new name.

  **A `Decimal128` at an *indexed* path is a different case, and is not a
  miss.** The order cannot rank one, so no index can key such a document: it goes
  in the index's unkeyed run and every scan rechecks it, which is why it is found
  rather than lost. That is `unkeyed` on the listing, and it predates this
  release.
- **`undecidable` on every index** in the listing, `describe` and
  `createIndex`: how many documents the index holds because its partial filter
  could not decide them ([ADR-185](docs/decisions.md)). **Always present**, and
  `0` on an index with none, beside `unkeyed`, which keeps meaning documents
  the index could not key. A typed client that declares an index's fields needs
  the new one. `explain` reports the same run per query as
  **`undecidableCandidates`**, beside `unkeyedCandidates`, so the re-check an
  owner is told to watch is visible where they would look for it.

- **`kimmy_task_retries_total{task}`** (one instrument per task on the OTLP
  bridge, `kimmy.task.retries.<task>`) counts the times a supervised background
  task retried its work in place after a transient failure
  ([ADR-184](docs/decisions.md)). Every supervised task has a sample from the
  first scrape, at 0. A rising count is the node recovering by itself and needs
  no action; a count that **keeps** rising while that task's work does not
  progress is a task retrying something permanent — alive, and doing nothing. A
  scrape config or a golden list that enumerates series needs the new name.

### Changed

- **A node now refuses to start when a configured duty cannot start**: a
  webhook delivery client that will not build, replication TLS that will not
  start, or the HTTP client that re-fetches the OIDC provider's JWKS — each
  used to log once and serve without that duty, so a node that stops starting
  after this upgrade is reporting a condition that was already true (why, under
  Fixed, with [ADR-184](docs/decisions.md)).
- **A background task that dies now stops the process**, with **status 70** and
  the dead task named at `WARN` on the next start, where the process used to
  run on without it; restart it the way you already restart a node, which
  compose and Kubernetes both do on any non-zero exit (same entry under Fixed).
- **Two partial filters that differ only in a nested key order, or in `0.0`
  against `-0.0`, are now two index definitions**, so re-creating an index with
  one where the other stands answers `409` rather than succeeding and keeping
  the filter already there (why, under Fixed, with
  [ADR-182](docs/decisions.md)).

### Fixed

- **The licence-boundary check now sees every crate it is meant to guard.**
  `scripts/check-license-boundary.sh` fails the build if the Apache-2.0
  `kimmy-client` takes a normal dependency on a crate under the workspace's
  AGPL-3.0-only licence — the separation [LICENSING.md](LICENSING.md) promises.
  It decided which crates those are from a list written out inside the script,
  and that list had drifted from the workspace: `kimmy-egress` and
  `kimmy-fuzz-harness` were both missing, so a dependency on either would have
  been reported as no dependency at all. The list is now derived from
  `[workspace] members` and each member's own manifest, so a crate added later
  is covered without anyone remembering, and the check fails loudly rather than
  passing quietly if that derivation ever yields nothing. No crate in this
  release crossed the boundary; nothing shipped wrong.
- **A background task that dies now stops the node, instead of dying silently**
  ([ADR-184](docs/decisions.md)). Release builds unwind rather than aborting, and
  every long-lived task's handle was held without being watched until shutdown.
  So a task that panicked, or returned an error, was gone until someone
  restarted the process — and nothing said so. The worst of those is the session
  invalidator: **while it was dead, a token revoked on this node kept working
  until it expired.** A dead retention collector grew the oplog until the disk
  filled; a dead stall probe left `kimmy_runtime_stall_seconds` reading 0, "no
  stall", for ever.

  Every such task is now supervised. A panic, or a return that should not have
  happened, **exits the process with status 70** after recording which task died
  and how; the next start reports it at `WARN`, naming the task. Restart it the
  way you already restart a node — compose and Kubernetes both do it on any
  non-zero exit — and it comes back. A transient error is retried in place with
  backoff and never returned, which is what used to stop embedding for good.

  **A panic in a request handler still does not stop the node.** Supervision is
  per task and by name for exactly that reason: `panic = "abort"` would have
  turned a crafted request into a way to stop your node, and a test holds that
  open.

  **Three failures that were silent are now startup failures.** A webhook
  delivery client that will not build, cluster TLS that will not start, and the
  HTTP client for OIDC key refresh, each used to log once and leave the node
  serving without that duty — webhooks undelivered, no peer able to pull from
  this node, or every federated token refused until someone restarted. All three
  now fail the start. If a node stops starting after this upgrade and the log
  names one of them, that condition was already true and was not being reported.

- **A replicated index definition this build refuses for its operator no longer
  fails the whole replication round.** `sync::settle` decided which errors are
  refusals of the request from a hand-written list of three, and the
  partial-filter parser returns a fourth — `UnsupportedOperator`, which is a
  different variant from `Unsupported`. So a definition carrying an operator
  this build does not know failed the round instead of being skipped, and failed
  again on every retry; a snapshot page carrying one failed as a whole, so the
  member could not catch up from that peer at all. It is now skipped, counted in
  `kimmy_sync_ddl_refused_total` and warned, as the designed path always did for
  other refusals — the refusal class set out in
  [ADR-123](docs/decisions.md), whose rule is unchanged: this only makes the
  code match it.

  **Latent until now:** no release before this one accepts an operator that a
  released build refuses, so there is no path between them. It would have opened
  the first time a release grew the partial-filter language, during the roll, on
  every member not yet upgraded. Which errors are refusals is now decided beside
  the error type by an exhaustive match with no wildcard, so a variant added
  later does not compile until it has been classified.

- **A partial index now holds what `find` with its filter returns,
  and is used only for a query whose every match it holds**
  ([ADR-183](docs/decisions.md), and [ADR-185](docs/decisions.md) for the
  `Decimal128` exception, which is closed below). Membership had its own rule, which differed
  from `find` in three ways:
  - it never matched a whole array, so `{k: [1, 2]}` did not hold a document
    whose `k` is `[1, 2]`;
  - it did not count an empty array as present;
  - it compared across types, so `{size: {$gt: 5}}` held strings, documents
    and booleans.

  And the planner judged a query contained by reasoning across types too. A
  query answered from a partial index could therefore miss documents a
  collection scan returns: 18 such cases were found. A unique partial index
  was enforced on the wrong documents. Existing partial indexes are rebuilt
  at startup (above), and duplicates the rebuild finds in a unique one are
  reported as a replicated build's are, not refused.

- **A query answered from a partial index no longer misses a document holding a
  `Decimal128`** ([ADR-185](docs/decisions.md)). The canonical order ranks a
  `Decimal128` equal to *every* number, because there is nothing exact to
  compare it with. So a stored `Decimal128` satisfies `{k: 7}` and fails
  `{k: {$gt: 5}}`, and an index filtered on `{k: {$gt: 5}}` did not hold it —
  while the planner would still answer `{k: 7}` from that index, because
  `7 > 5` for every number. **The document was returned by a collection scan
  and missed by the indexed query, silently.** A reviewer's differential found
  825 (filter, query) pairs that lost documents this way, every one of them
  involving a stored `Decimal128`.

  Such a document is now **held by the index** — in a run of its own, which
  every scan re-checks against the full filter — even when the filter does not
  select it. Index membership is a superset of what `find` selects, exact except for
  values the order cannot rank. This costs no index use: the planner chooses
  the same indexes it did before.

  **Nothing you write changes.** A `Decimal128` is still refused as a filter
  operand, an index bound, a sort key and an expression literal, so only a
  stored document value reaches this case. A **unique** partial index does not
  enforce anything on such a document and does not refuse it, because a partial
  unique constraint applies to the documents its filter selects. A **TTL**
  index never expires one.

  **It costs index size**, and the listing's `undecidable` figure and the new
  counter, both [above](#added), say how much. This was pre-existing — 0.33.0
  and earlier behave the same way — and is fixed by the same schema 3 → 4
  rebuild [above](#0340---2026-09-22), with no separate migration.
- **`count`, a sorted `find` and a write's `explain` no longer see a document
  an index cannot key twice.** A query range with an open low end — `$lt` or
  `$lte` on an ascending field, `$gt` or `$gte` on a descending one — walked
  the index's unkeyed run again after the scan had already read it, so a
  document filed there was counted twice, returned twice by a sorted `find`,
  and reported twice among `explain`'s entries read. Plain `find`,
  `aggregate`, `update` and `delete` de-duplicate, and were right. This is
  pre-existing, since documents an index cannot key were first filed rather
  than refused ([ADR-139](docs/decisions.md)); the partial-index fix above
  would have made it common. Every query range now starts above the index's
  sentinel runs ([ADR-185](docs/decisions.md)).

- **A partial index's filter keeps its types when it is stored**
  ([ADR-182](docs/decisions.md)). Collection metadata stored a small `Int64`
  in a `partialFilterExpression` as an `Int32`, and a generic `Binary` as an
  array of integers. So an index with a binary in its filter covered the
  documents holding that array and not the ones holding the binary, on every
  member. The filter is now stored as sent, and an index created with it
  covers what it says. Nothing changes on the wire, and an older build reads
  the new form. **A filter stored by an earlier build is not converted back**,
  because nothing records whether an array was a converted binary or exactly
  what was written. Each open now logs every partial index whose filter holds
  an array, saying it *may* have been converted. If yours was created with a
  generic `Binary` value, drop and recreate it.

  **A filter holding `NaN` no longer crashes the node.** Keeping the type
  exposed a comparison that was never reflexive: the "is this still the
  definition I read?" check compared collection metadata with `==`, and
  `NaN != NaN`, so it could never pass — and each caller retried by calling
  itself, so a partial filter holding `NaN` made the next index change on that
  collection abort the process, on every member that applied it. Before this
  release the store turned a `NaN` into `null`, so both sides of the comparison
  matched by accident and 0.33.0 is unaffected. The check now compares the
  stored encodings, which is reflexive for every value. The retry is a loop
  rather than a self-call, so it cannot exhaust a stack, and it gives up after
  10,000 attempts — a number no contention reaches, since concurrent schema
  changes to one collection queue behind each other and the last of 64 can lose
  63 races with nothing wrong. A client that reaches it gets a `500`
  `storage failure`; the server log names the collection.

  **Creating the same `NaN`-filtered index twice is no longer a conflict.** The
  check that decides whether an index already under the name is the one asked
  for made the same comparison, and refused the identical definition as "a
  different `partialFilterExpression`". Two members that created it
  independently replaced one index with the other, rebuilding it, instead of
  agreeing on its creation stamp. Filters are now compared as the store holds
  them, and **`0.0` and `-0.0` now count as two values**, because the store holds
  them as two.

  **A filter's nested key order is now part of its definition, as `find` reads
  it.** `find` compares an embedded document field by field, in order, so
  `{k: {a: 1, b: 2}}` and `{k: {b: 2, a: 1}}` select different documents — but
  the check above ignored key order at every depth. Re-creating an index with a
  nested order swapped answered `200` and **kept the old filter**, and two
  members creating it with the two orders each kept their own for good, holding
  different documents under one index, with no warning. That re-create is now a
  `409`, and two members settle on the later definition as any two rival
  definitions do. Order at the **top level** still does not count: a filter is
  a conjunction of its fields. This is pre-existing — 0.33.0 behaves the same
  way.
- **Dropping a large index no longer stalls every write for tens of seconds,
  or needs gigabytes of free disk while it runs.** The storage call that
  cleared an index's entries was slow in the way that matters. For 742,858
  entries it held the single writer for 35 s and grew the file from 2.1 to
  12 GiB before handing the space back over the next commits. Entries are now
  removed by key, still in one transaction: 0.5 s, with no growth. The same
  call ran in four other places, fixed the same way:
  - a peer's later definition of an index replacing this node's (ADR-132),
    which happens with nobody choosing it;
  - the end of a whole-database snapshot, releasing its held marks, where
    releasing 19,968 marks grew the file eightfold;
  - rebuilding the oplog arrival index at open;
  - moving a collection to its derived id.
  The space was always handed back after the fact, so there is nothing to
  clean up.
- **TTL expiry no longer deletes documents its index's partial filter does not
  select** ([ADR-181](docs/decisions.md)). A TTL index with a partial filter
  could delete documents outside it, in two ways.
  - The index's membership compared across types, so `{size: {$gt: 5}}` held
    strings, documents and booleans, and expiry deleted them: one pass over
    five expired documents deleted four where the filter selects one.
  - A document moved out of the filter between the pass reading its candidates
    and the delete was deleted anyway.

  The delete now re-checks the filter, read as `find` reads it, on the
  document as it stands, beside the date it already re-checked. **Documents
  already deleted this way are not recovered.** `find`'s own answers do not
  change: the evaluation of `$exists`, equality and the comparisons moved into
  a shared place, and a differential over 160,744 cases shows identical
  results before and after.

  **A pass now resumes where the last one stopped**, instead of starting
  from the oldest expired document every time. Otherwise the documents the
  filter now declines, which stay in the index until it is rebuilt, came
  first on every pass and stopped expiry for that index altogether. **When
  TTL fires changes for one case:** a document that is already expired when
  written, and is dated behind where the pass has reached, waits until the
  pass comes round again. That is at most `ceil(expired candidates / 1,000)`
  passes of `storage.ttl_interval_secs` each. A TTL index whose stored filter
  this build cannot parse is skipped, deleting nothing, with a warning that
  names it.
- **A member that caught up by snapshot now serves onward the index
  definitions it restored** ([ADR-180](docs/decisions.md)). A snapshot wrote
  each definition as state with no entry behind it, while completing the
  snapshot granted the member coverage of the stamp it was created at. So a
  member pulling from it was served a window without the index, moved past
  it, and was never served it again: that member lacked the index
  permanently, and nothing counted it. For a unique index, that member then
  accepted duplicates its peers refused. The restore now appends the entry
  the index's origin logged, at the origin's stamp, in the same commit as the
  definition. It leaves an entry it already holds untouched, and a chain of
  snapshot hops still ends with the origin's one entry. **Only index
  definitions are fixed.** A collection created, a vector configuration, and
  the removals (a collection, an index, a configuration turned off, a
  document) can still fail to reach a member through a peer that caught up by
  snapshot, because a snapshot page does not carry what their entries need.
- **Every member now builds an index from its definition as stored, and its
  `CreateIndex` entry carries that definition** ([ADR-180](docs/decisions.md)).
  This changes what a local create builds, answers and logs, not only what a
  restore appends. Collection metadata stores a partial filter's small `Int64`
  as an `Int32` and a generic `Binary` as an array, so the filter a client sent
  was not the filter any member holds. The member that created the index built
  it from the filter as sent. A peer built from whatever the entry carried, and
  a member restoring from a snapshot built from the stored form, so members
  could hold different memberships for one definition. The create now answers
  with the filter its listing shows. The entry carries that filter and
  `multikey: false`: each member sets `multikey` from its own documents, and no
  member reads it from an entry. **For a partial filter holding a generic
  `Binary` this is deliberately worse on the member that creates the index**,
  until the partial filter itself is fixed. That member no longer indexes, and
  a TTL index no longer expires, the documents already present that match the
  binary. It only held them until each was next written, and every member now
  agrees.

## 0.33.0 - 2026-09-21

**A minor, for one additive series; nothing breaks.**
`kimmy_embed_skipped_no_shadow_total` is new on `/metrics` and on the OTLP
bridge ([ADR-178](docs/decisions.md)), which a scrape config or a golden list
that enumerates series needs. No existing series, label or type changes, and
nothing on the wire, on disk, in configuration or in packaging changes.

**Otherwise this release is one defect, found ten times: a replicated change
judged before it held the single writer.** Nine of the ten fixes are that
shape. A member read a collection, an index definition or a tombstone through
a read transaction, took the writer, and then acted on an answer another apply
had made stale in between — writing a document into a collection buried
meanwhile or into the one recreated after it, dropping a collection recreated
since, bringing back a collection or a vector shadow dropped elsewhere, or
losing one of two schema changes made at once. Each is now judged again under
the writer ([ADR-178](docs/decisions.md),
[ADR-179](docs/decisions.md)). None of them was visible to a client: both
applies succeeded and the window was witnessed, so replication did not bring
the divergence back.

**The tenth is about time rather than order.** A sync round's deadline no
longer encloses this node's own apply, so a slow local apply stops being
counted as a failure of a peer that answered at once; and what an apply
refused, declined or skipped is now counted by the commit that makes it final
([ADR-177](docs/decisions.md)).

### Added

- **`kimmy_embed_skipped_no_shadow_total`** (`kimmy.embed.skipped_no_shadow` on
  the OTLP bridge) counts documents and scans the embedding worker skipped
  because a collection is configured for vectors and has no shadow collection
  on that node ([ADR-178](docs/decisions.md)). Should read 0. The worker used
  to stop for good on such a collection.

### Fixed

- **A sync round whose own apply takes longer than 30 s is no longer counted as
  a failure of the peer** ([ADR-177](docs/decisions.md)). The round's deadline
  enclosed this node's apply, which runs to completion regardless, so a slow
  local apply against a peer that had answered at once raised
  `kimmy_sync_failures_total` and backed the healthy peer off. The deadline now
  charges only the time spent outside this node's applies; a slow peer still
  fails the round. And what an apply refused, declined or skipped is counted
  by the commit that makes it final, so a pulled or pushed window that fails
  counts in `kimmy_sync_ddl_refused_total`, `kimmy_sync_ddl_declined_total` and
  `kimmy_sync_entries_skipped_total` what it would have counted up to where it
  stopped, and what it did not reach is counted by the next delivery. Both
  used to count nothing for a window that failed: a decline, a refusal a later
  commit had covered, and everything in a window that failed after its last
  commit went uncounted.
- **A dropped vector shadow collection stays dropped, and a shadow commits
  with its configuration** ([ADR-178](docs/decisions.md)). A client's
  configuration creates and logs the shadow before the configuration, as
  before, now in the same commit. A member applying a peer's configuration
  without the shadow's creation used to mint the shadow at its own clock and
  log it, which could bring a shadow dropped elsewhere back to every member; it
  now makes it at the configuration's stamp, without logging it, and not under
  a newer drop of the shadow it holds. A snapshot page makes no shadow: a
  scoped snapshot of a configured collection now pulls the peer's snapshot of
  its shadow too, where it used to mint one at this member's clock, and
  restores no shadow whose collection this member has dropped since. And the
  embedding worker's rescan no longer stops for good on a collection whose
  shadow is missing.
- **A replicated document no longer lands in a collection dropped while it
  applied, or in the collection recreated after that drop**
  ([ADR-179](docs/decisions.md)). A member judged
  the first document of a replicated run against its collection before taking
  the single writer. When a pull or push applying the drop, or the drop and a
  recreation, landed in between, the document was written under the buried
  collection, or into the recreated one below its floor, where the member then
  held a document its peers did not. It is judged again once the run holds the
  writer; documents already held still take no writer of their own.
- **A replicated drop no longer deletes the collection recreated after it.**
  A member applying a drop read the collection, then took the single writer and
  removed whatever stood under its name. When another apply of the same drop,
  the recreation that followed it and a write into the new collection landed in
  between, the drop removed the recreation and its documents; both applies
  succeeded and the window was witnessed, so replication did not bring them
  back. The divergence check reported the collection missing and a repair from
  a peer restored it, but until then the member answered without it. A drop now
  reads what stands under the writer and leaves a later incarnation alone.
- **A replicated creation no longer brings back a collection dropped while it
  applied.** Its check against the drop's tombstone was made before the single
  writer, so a pull or push applying the creation and the drop after it could
  land in between, and the creation then made the collection its peers had
  dropped. A snapshot restore of the dropped life had the same gap. The
  tombstone is now judged again under the writer.
- **Of two drops of one collection sent at once to one member, the second now
  answers `200 {"dropped": false}`**, as a retried drop already did, and logs
  nothing. It used to answer `{"dropped": true}` and replicate a second drop of
  its own, stamped after the first.
- **Two schema changes to one collection at once no longer lose one of them.**
  An index create, an index drop, a vector configuration and turning vectors off
  each read the collection's definition, then took the single writer and wrote
  their copy of it back. A change that committed in between was erased: of two
  index creates on one member both answered success and only one definition
  survived, its rival's entries left behind with no definition over them; a
  drop could bring back an index dropped meanwhile, or erase one created
  meanwhile; and a replicated drop of an index not yet held recorded only its
  tombstone while an index of that name was created under it. Each now checks
  the definition again once it holds the writer, and decides afresh from what
  stands if it changed.
- **A replicated index creation or drop no longer passes over a change that
  landed while it applied.** A creation checked the index's tombstone before
  the single writer, and built an index under a drop recorded in between; a
  drop checked whether the index was created after it before the writer, and
  removed a recreation that landed in between. Both are judged again under the
  writer.
- **A dropped collection's vector configuration and indexes no longer land on
  the collection recreated after it.** Through replication: a vector
  configuration, turning vectors off, or an index creation from before a drop
  applied to the recreated collection when a window carrying it was served
  again, or when it applied while the drop and recreation landed; a
  configuration could also write the dropped collection's definition back over
  the new one, and mint a vector shadow collection whose creation replicated.
  Through a snapshot page from a member behind on the drop: the old
  collection's indexes and vector configuration were restored into the new one.
  Each is now judged against the collection that stands, under the writer, and
  a vector shadow is created in the same commit as the configuration it serves.
- **A schema change confirmed right after its collection was created no longer
  reports a member pending that holds it.** A member applying a peer's push
  while its own sync round applied the same collection creation could fail the
  whole window on "collection already exists"; the push then read
  `peer closed the connection` and named the member in `confirmation.pending`,
  and a sync round that lost the same race backed off and fetched the window
  again. A creation found already made by the other apply now counts as
  applied. And a member that cannot apply a pushed window now tells the pusher
  why, so the `pending` reason names the cause instead of a closed connection.
  The same check-then-create race is closed where else it lived: two applies of
  one vector configuration creating its shadow collection (the second failed
  its window), a snapshot restore creating a collection a pull created
  meanwhile (the page failed), and two requests setting up a system collection
  on first use (the second could be answered `409` once).

## 0.32.0 - 2026-09-17

**A minor, for additive series; nothing breaks.** A hold of the single writer
now says what it was made of, and serving a peer's pull says what it cost the
serving member ([ADR-176](docs/decisions.md)): 12 new series on `/metrics` and
on the OTLP bridge. It is a minor because those are features, and a scrape
config or golden list that enumerates series needs them; no existing series,
label or type changes.

**The series measure where a hold's time goes; they do not shorten it.**

Nothing on the wire, on disk, in configuration or in packaging changes. The
change-stream and oplog guides are corrected: resume tokens from before 0.30.0
are still accepted (*Fixed*).

### Added

- **A hold of the single writer says what it was made of**
  ([ADR-176](docs/decisions.md)). Under load, throughput has matched one over
  the mean hold, and nothing said why a hold got longer. These series measure
  it; they change nothing about how writes are made.
  - **`kimmy_write_lock_held_component_seconds_total{holder,component}`**: what
    the holding thread was doing. `read`, `write` and `sync` are time inside the
    storage file's page reads, page writes and fsyncs. `cpu` is work on the CPU
    outside those. `off_cpu` is the rest, which is scheduling or lock
    contention. The five add up to the hold.
  - **`kimmy_write_lock_held_phase_seconds_total{holder,phase}`**: where in the
    transaction. `work`, then `counts` (the live-count flush), then `commit`.
    They add up to the hold.
  - **`kimmy_write_lock_held_io_bytes_total{holder,io}`**, to tell more pages
    from slower ones.
  - **`off_cpu` is a residual**: anything the other components miss lands in
    it. Read a rise in it beside
    **`kimmy_write_lock_held_write_estimated_seconds_total{holder}`**, which
    bounds how much of it the CPU sampling could have misattributed (0 for
    single-document writes) and bounds nothing else. **`kimmy_write_lock_held_overcounted_total{holder}`** should read
    0, and **`kimmy_write_lock_held_cpu_unmeasured_total`** is 0 on Linux and
    macOS.
- **Serving peers' pulls says what it costs the serving member**
  ([ADR-176](docs/decisions.md)): `kimmy_sync_served_windows_total`,
  `kimmy_sync_served_entries_total`, `kimmy_sync_serve_passed_entries_total`
  (what the walk examined and did not send), the `kimmy_sync_serve_walk_seconds`
  histogram, and the walk's page reads in
  `kimmy_sync_serve_walk_read_seconds_total` and `_read_bytes_total`.
- **All of it is on the OTLP bridge**, one instrument per holder and label
  value. **That is 12 new series and 165 new samples on `/metrics`**, most of
  them the decomposition across all twelve holders, and 151 new bridge
  instruments. A scrape config or golden list that enumerates series needs
  them.
- **Overhead:** about 23 µs per single-document hold and 0.29 ms per bulk of
  1,000 on Linux, 0.05% and 0.17% of the holds last measured under load. That
  is itemised from each piece's measured cost; an A/B on a Mac could neither
  show it nor rule out 1%.

### Fixed

- **The change-stream and oplog guides no longer read as if resume tokens from
  before 0.30.0 stopped being accepted after 0.30.x.** They are still accepted,
  as ADR-173 and [docs/compatibility.md](docs/compatibility.md) allow: 0.30.x
  was the guaranteed minimum, not an end date. A later minor may refuse them,
  and its release notes will say so.

## 0.31.0 - 2026-09-16

**A minor, for one integer becoming a decimal.** `kimmy_replication_lag_seconds`
reads to the millisecond, so a scraper that parsed it as an integer, or an OTLP
pipeline that typed `kimmy.replication.lag` as an integer gauge, needs to accept
a double; *Changed* has it. Everything else here is new series.

**The new series measure the replica landing-time regression; they do not cure
it, and its cause remains open.** They say where a pull's time goes, so a later
round can find that cause ([ADR-175](docs/decisions.md)).

Nothing on disk, in configuration or in packaging changes, and nothing else on
the wire.

### Added

- **A sync pull says where its time went** ([ADR-175](docs/decisions.md)). What
  0.30.1's notes said was missing to settle the replica landing-time regression.
  - **`kimmy_sync_pull_seconds{phase}`**, a histogram per pull of a peer's
    oplog. `serve` is the peer's walk and the wire. `wait` is this member
    queueing for its single writer. `apply` is the batch's own work, less that
    wait. They are disjoint and add up to the pull.
  - **`kimmy_sync_pulled_entries_total`**, the entries pulls carried. Divided
    into `apply`'s sum, it gives what one entry costs, whatever the batch sizes.
  - **`kimmy_sync_entry_wait_seconds`**, a histogram per pull of how long the
    oldest entry this member lacked had waited before a pull carried it: the
    time before any pull starts, which the other series cannot see.
  - **`kimmy_sync_entry_wait_ahead_total`**, pulls whose oldest lacked entry was
    stamped ahead of this member's clock. Clock skew between members, counted
    rather than recorded as a wait of zero.
  - **`kimmy_sync_contacts_total{ended}`**: `caught_up`, `budget`, `ceiling` or
    `failed`. `budget` is a backlog carried into the next tick because the
    tick's time ran out.
  - **On the OTLP bridge** as the histograms' sums and counts and the counters,
    one instrument per label value. The buckets stay on `/metrics`, as every
    histogram's do.

### Changed

- **`kimmy_replication_lag_seconds` reads to the millisecond.** It was whole
  seconds, rounded down, so it could not read an effect of a few seconds. The
  name, and what it measures ([ADR-122](docs/decisions.md)), are unchanged.
  - **A scraper that parsed it as an integer** needs to accept a decimal.
  - **On the OTLP bridge** `kimmy.replication.lag` is now a double gauge rather
    than an integer one.
- **What the lag gauge reads while entries wait is now documented.** It is
  measured once a tick, after the tick's last pull, against what the peer had
  when that pull opened. Data waits for the next tick, so the gauge reads 0
  through a wait of up to `cluster.sync_interval_secs`. It is non-zero only
  when a tick ended part-way through a backlog. This is how it has always
  behaved, and nothing about it changes here; `docs/operations.md` now says so
  beside the gauge, and `kimmy_sync_entry_wait_seconds` shows the wait.

## 0.30.1 - 2026-09-16

**A patch, and a narrow one.** The live-count bookkeeping moves from once per
entry to once per transaction: each collection's live document count, and the
mark beside it, are written when a transaction commits rather than for every
entry in it ([ADR-174](docs/decisions.md)'s addendum). On a local bulk insert of
1,000 documents that is about 16% (29.9 ms to 25.1 ms, medians of five trials,
with ranges that do not overlap), and the fixed form is indistinguishable from a
control with the bookkeeping compiled out.

**It is not shown to cure the replica landing-time regression round 0340
measured against 0.30.0, and the cause of that regression remains open.** On a
replicated batch the difference was not resolvable above the benchmark's own
spread. What would settle it is a sync apply-duration series measured from
inside the apply path, which [ADR-174](docs/decisions.md) names.

Nothing on the wire, in configuration, on disk or in packaging changes.

### Changed

- **Each collection's live document count, and the mark beside it, are written
  once per transaction rather than once per entry in it.** Since 0.30.0 every
  applied entry opened the live-count table, rewrote the one-row mark table and
  read the oplog's newest key. A replicated batch is one transaction of up to
  1,024 entries, so that work repeated up to 1,024 times inside a single
  commit, where no commit or fsync counter could see it. It is now gathered as
  the transaction writes and stored once when it commits — in the same commit
  as the entries that moved it, so a write that fails still takes its count
  back with it.
- **What it was measured to be worth.** On a local bulk insert of 1,000
  documents in one transaction, about 16% (29.9 ms to 25.1 ms, medians of five
  trials on one Mac). That is the one measurement the benchmark resolves: the
  two ranges behind those medians, 29.23–31.45 ms and 24.34–25.71 ms, do not
  overlap, while this change and a control built with the bookkeeping
  compiled out (24.81–28.06 ms) overlap completely. On a replicated batch, and
  on a single-document insert, the difference was **not resolvable** above the
  benchmark's own run-to-run spread. **This is not shown to cure the replica landing-time regression
  reported against 0.30.0**; treat the cause of that as still open.
  [ADR-174](docs/decisions.md) records the numbers, and what the benchmark
  could and could not see.
- **Nothing to do on upgrade.** No on-disk change, no configuration change and
  no migration. Both tables keep their meaning and their contents, a start on
  0.30.0 data neither rebuilds nor converts them, and the startup rebuild
  described under 0.30.0 is unchanged ([ADR-174](docs/decisions.md)).

## 0.30.0 - 2026-09-15

**A minor. Read both entries under *Changed* before upgrading.** A change
stream's resume token carries more than an entry now ([ADR-173](docs/decisions.md)),
and each collection keeps its live document count in two new tables
([ADR-174](docs/decisions.md)), which the first start of this release builds.

**The roll, and what to expect during it.**
- **A 0.29.x member refuses a 0.30.0 token** with `400 bad_request`. A client
  whose stream is cut and resumes on a member not yet rolled fails until the
  roll completes. Tokens 0.29.x and earlier issued are accepted through 0.30.x.
- **The first start of 0.30.0 rebuilds the live counts before it serves**,
  reading the header of every document record, and logs `rebuilt the live
  document counts before serving` at `INFO` with `records` and `elapsed_ms`. On
  a store larger than the page cache, or with a cold one, that is minutes: a
  readiness probe that gives up sooner restarts the node into the same walk.
  The same rebuild runs after `kimmyd restore`, and after an older build has
  written to the database.
- **Going back is not symmetrical.** A member downgraded to 0.29.x stops its
  embedding worker at start, because its recorded position is in the new token
  format; restoring a backup taken on 0.30.0 onto 0.29.x does the same. A
  0.29.x build otherwise opens a 0.30.0 store safely: it ignores both new
  tables, a backup carries neither, and the next 0.30.0 start rebuilds the
  counts.

**One new `/metrics` series**, `kimmy_sync_held_marks`, on the OTLP bridge as
`kimmy.sync.held_marks`. Nothing is removed or renamed.

**The roll is not evidence of mixed-version compatibility**
([docs/compatibility.md](docs/compatibility.md)). 0.30.0 rolls member at a
time, with no held mixed-version phase.
- **Nothing changes on the cluster wire**, so what a roll would have exercised
  is unchanged from 0.29.0, and its evidence is still the tests beside the
  protocol: `ask_entries_marked_crosses_a_version_boundary_in_both_directions`
  and `ask_entries_crosses_a_version_boundary_in_both_directions`, which decode
  each request as an older member reads it and an older request as this release
  reads it, and
  `a_requester_naming_spans_asks_a_sender_that_ignores_them_for_no_more_than_before`.
- **What is new is a client contract, not a member one.** Resume tokens never
  cross between members, so the roll needs no ordering. The compatibility
  window is held by `a_single_stamp_token_issued_before_0_30_still_decodes`,
  which decodes the 0.29 byte layout, and
  `a_single_stamp_token_naming_an_entry_this_member_lacks_resumes_after_its_stamp`.

### Added

- **`kimmy_sync_held_marks`, a gauge of the entries a member holds as state**
  ([ADR-169](docs/decisions.md), [ADR-172](docs/decisions.md)).
  - **What it shows.** Entries a snapshot page, a carried delete or a scoped
    repair wrote above the member's advertised vector, still waiting to arrive
    as history.
  - **Why it was needed.** Nothing showed whether a member held any:
    `kimmy_sync_held_marks_released_total` moves only when a mark goes. While
    the gauge is non-zero, the member's pulls name those entries to its peers
    as spans, which the peers walk their oplog to serve.
  - **Cost.** Read at scrape from the table's row count, so free at any size.
  - **Where.** On the OTLP bridge as `kimmy.sync.held_marks`. Unlabelled.

### Changed

- **A change stream resumed on another member misses nothing**
  ([ADR-173](docs/decisions.md)).
  - **The defect.** A resume token named only the last delivered entry, and a
    member translated it to where *it* held that entry, which is not where the
    member that issued the token held it. A client that failed over mid-stream
    lost events silently when the member it resumed on had not yet received the
    token's entry, had superseded that write, or was built from a snapshot: the
    stream opened at the tail. Where that member did hold the entry, events it
    had taken in before it were skipped.
  - **Now.** A token also carries the member that issued it and the vector
    through which its stream had delivered. Resumed on that member it is exact.
    On any other it delivers every event the stream had not sent, and may repeat
    events sent shortly before the token: at most one read, up to 1,024 events,
    once the stream has caught up. A stream that has not caught up since it
    opened can repeat everything since it opened.
  - **Tokens are longer**: 164 characters on a three-member cluster, from 35.
  - **Tokens issued by 0.29.x and earlier are accepted through 0.30.x.** They
    resume as before where the member holds the entry, and otherwise from the
    first entry stamped after it rather than at the tail. A later minor may
    refuse them ([docs/compatibility.md](docs/compatibility.md)).
  - **A 0.29.x member refuses a 0.30.0 token** as `400 bad_request`. During a
    roll, a client that resumes on a member not yet upgraded fails until the
    roll completes.
  - **New `410 resume_token_expired` cases**: a token naming an entry a rewind
    discarded, and a token from another member whose vector is below what the
    resuming member's retention has collected.
  - **Downgrading a member to 0.29.x stops its embedding worker at start.** The
    worker's recorded position is written in the new format, which 0.29.x
    cannot read (`embedding worker stopped` in the log). The same happens when
    a backup taken on 0.30.0 is restored onto 0.29.x.

- **Each collection's live document count is kept, and the divergence check
  reads it instead of walking the collection** ([ADR-174](docs/decisions.md)).
  - **What it saves.** Both members of every contact walked the probed
    collection, reading every page of it. On a 400 MiB collection that measured
    about 438 MiB read per contact, with resident-memory steps as redb's cache
    churned under it. The check now reads one value on each member.
  - **Kept how.** The count moves in the same transaction as every document
    write, and a source-guard test fails on any write that does not move it.
  - **One-time startup cost.** The first start of 0.30.0 rebuilds every count
    before the node serves, reading the header of every document record, and
    logs `rebuilt the live document counts before serving` with `records` and
    `elapsed_ms`. On a store larger than the page cache, or with a cold cache,
    that takes minutes. The same rebuild runs after `kimmyd restore` and after
    an older build wrote to the database.
  - **Write path.** Every oplog append writes one more small row. The measured
    cost is in ADR-174.

### Fixed

- **The divergence check's count no longer copies or decodes the documents it
  counts** ([ADR-133](docs/decisions.md)'s addendum). Both members of every
  contact count the probed collection. The requester copied every document's
  body to read one byte of its header, and the answering peer parsed every
  document into BSON. Both now read only each record's header.
  - **Saved:** the CPU and the per-record heap on both sides of every contact.
  - **Unchanged: the bytes read.** The walk still loads every page of the
    collection, because redb keeps a value in the page that holds its key.

## 0.29.1 - 2026-09-15

**A patch: a change stream on a recreated collection no longer refuses to
open.** A collection recreated under a dropped name could not be watched —
`410 resume_token_expired`, tail and `from_start` alike — for as long as the
drop's tombstone outlived the drop's oplog entry. That is every recreated
collection on a member running `tombstone_retention_secs` above
`oplog_retention_secs`, and one on a member that took the drop's tombstone from
a peer by snapshot. Nothing changes on the wire, on disk, in configuration or in
packaging; the one other entry is documentation.

### Fixed

- **A recreated collection can be watched after its drop's oplog entry is
  collected.** A collection watch — the tail as well as `from_start` — on a
  collection recreated under a dropped name answered `410
  resume_token_expired` whenever the drop's tombstone outlived the drop's oplog
  entry, and kept doing so until the tombstone was collected. Latent since the
  incarnation clamp shipped; exposed by a retention deviation, and hit by any
  operator running `tombstone_retention_secs` above `oplog_retention_secs`, and
  by a member holding a peer's tombstone from a snapshot. An open without a
  token now always succeeds, `from_start` beginning at the first retained entry
  stamped after the drop; a resume token from before the drop is still `410`.
  Found in round 0330.

### Documented

- **`docs/operations.md` states what a backup costs in memory.** The walk reads
  every page of the store through redb's read cache, so on a store larger than
  `storage.cache_bytes` resident memory rises to the cache cap (256 MiB by
  default) and stays there under the allocator, as any full read does; the
  spilled image is file-backed and not resident. Round 0330 measured +91 MiB
  for a 531 MB backup on a partly warm cache. ADR-170's statement that the heap
  holds one read chunk carries a correction note.

## 0.29.0 - 2026-09-15

**A minor. Read the two entries under *Changed* before upgrading.** The backup
route now needs free disk beside the database and has no request deadline, and
the Rust client's `Error` gains variants an exhaustive `match` must handle
(ADR-170). The wire gains one defaulted field, `AskEntries.marked` (ADR-172),
which an older member ignores and does not send, so a member-at-a-time roll
needs no ordering.

**The roll is not evidence of mixed-version compatibility**
([docs/compatibility.md](docs/compatibility.md)). 0.29.0 rolls member at a time,
with no held mixed-version phase, so its wire compatibility rests on the tests
beside the protocol:
- `ask_entries_marked_crosses_a_version_boundary_in_both_directions` and
  `ask_entries_crosses_a_version_boundary_in_both_directions`, which decode the
  new request as an older member reads it and an older request as this release
  reads it;
- `a_requester_naming_spans_asks_a_sender_that_ignores_them_for_no_more_than_before`,
  which answers a 0.29.0 requester the way a 0.28.1 sender and an ADR-171 sender
  each serve.

ADR-172's live mixed-version test was prepared and parked for this release.

### Added

- **`kimmy_sync_held_marks_released_total` counts the entries a sync window
  releases from being held as state** ([ADR-169](docs/decisions.md)'s addendum). A member caught up
  by snapshot holds what the snapshot wrote above the vector it advertises until
  those entries arrive in position, and a member pulling from it leaves them
  meanwhile under `kimmy_sync_entries_skipped_total{reason="beyond_advertised"}`.
  That is the same label the ordinary race has always counted, so a few there
  and a stop could not say which had happened. The new series counts the release
  itself, once per entry, when the batch that released it commits. It is on the
  OTLP bridge as `kimmy.sync.held_marks_released`. One new `/metrics` series,
  nothing removed, nothing on the wire.

### Changed

- **A backup no longer holds its image in the member's memory.** `GET
  /v1/admin/backup` built the whole backup in the heap and kept it until the client
  had read the last byte. On a three-member test cluster with a 2 GiB limit per
  member, an 808 MB backup took a member to 1,789 MiB, and earlier rounds measured
  90% and 97%. The walk now writes to an unlinked temporary file beside
  `kimmy.redb`, closes its read transaction, and streams the file, so memory holds
  one read chunk and a slow client pins neither the database's pages nor the heap.
  See [ADR-170](docs/decisions.md), which amends ADR-041.

  **What to plan for.**
  - **Disk:** the data directory needs free space equal to one backup for the walk
    and the transfer. A backup that runs out answers `500`, and an `ERROR` line
    with `event` `backup failed` names the directory and the operating system's
    error. Nothing is left behind.
  - **No deadline:** `server.request_timeout_secs` no longer applies to this
    route, which would otherwise cut every real backup at 30 s. Headers arrive
    when the walk ends, which on a cold page cache can be many minutes. Use a
    read-idle timeout, not a total one.
  - **Additions:** the response now carries `Content-Length`, and
    `kimmy_backup_duration_seconds` is a new histogram of how long each backup
    took to produce, with its sum on the OTLP bridge as
    `kimmy.backup.duration_seconds`. The `served a backup` line gains
    `spill_bytes` and `elapsed_ms`.
  - **Unchanged:** the bytes of a backup and the restore.

- **The Rust client streams a download, and `kimmy backup` no longer fails on a
  backup longer than 30 s.** `kimmy-client` downloaded with its 30 s total
  timeout and collected the body in memory. For a download, `Builder::timeout` now
  means a read-idle timeout on the body: there is no total, and the wait for the
  response head is unbounded. See [ADR-170](docs/decisions.md).
  - **New public API:** `Client::download_to`, which streams into any `AsyncWrite`;
    `Error::Stalled`, returned when the body goes that long without a byte; and
    `Error::Io`, for a local write failure.
  - **Breaking for exhaustive matches:** `Error` is not `#[non_exhaustive]`, so a
    downstream exhaustive `match` on it stops compiling. Pre-1.0, no shim.
  - **`kimmy backup`** downloads to a partial file beside the destination and
    renames it into place only once it is complete and synced. A failed download
    leaves an existing file exactly as it was.

### Fixed

- **One write on a quiet member no longer makes every peer re-read the oplog
  above that member's previous write.** A pull asks from one position for every
  origin, the peer's own position on whichever origin it trails most, and the
  window read from it carried every other origin's entries above that position,
  which the puller already held. So one document written on a member whose
  previous local write was an hour old cost each peer a run of back-to-back
  pulls that applied nothing. It was measured on a three-member cluster at 306
  pulls and up to about 313,000 entries per peer in 67 s, and on 0.28.1 at 282
  pulls in 56 s. Every version roll triggered it once per member, because a member
  rewrites its topology record when its build changes. A window now passes over
  every entry the puller's witnessed vector already covers for that entry's
  origin, judged on the vector the puller already sends with its request. In the
  harness test (a debug build, one run; not yet re-measured on a cluster), the
  same write is one pull. The skipped entries are judged on their keys and never
  decoded, and the walk runs off the async worker.
  [ADR-171](docs/decisions.md) has the reasoning and why nothing a puller lacks
  can be skipped.

  A member holding an entry as state below its own position is no longer left
  out by this: see the next entry ([ADR-172](docs/decisions.md)).

  **Nothing to decide before upgrading, and no ordering in the roll.** Nothing on
  the wire changes: the vector was already sent. A member serves the shorter
  window from the moment it runs this release, whatever build pulls from it. A
  member still on the previous build serves the old window, so the roll itself
  can still show the drain against members not yet rolled. No new `/metrics`
  series. The `merged from peer` line reads the same, with fewer `pulls` and no
  run of `applied 0`.
- **An entry a member holds as state below its own position is released on the
  next pull.** A scoped repair that fills a hole leaves the document held as
  state (ADR-160), below what the member has witnessed of its origin. The skip
  above passed over it on every pull, so its mark stayed until the origin wrote
  again or retention collected the entry. `AskEntries` gains an optional field,
  `marked`: per origin, the span from the lowest to the highest such entry. The
  peer serves that span's entries, and the member releases them on arrival
  (ADR-169). The member asks even when it is behind on nothing.

  A span never turns a pull into a snapshot, because the horizon is still judged
  on the member's position. Entries the peer has already collected stay held
  until the member's own retention collects them.
  [ADR-172](docs/decisions.md).

  A span is walked once, a window at a time, from where the last window left
  it. Once a peer has been walked across a span, the span is dropped for that
  peer. It is asked from its bottom again only when a snapshot or repair adds a
  mark below where it resumed, or after five minutes. So neither a peer that
  cannot serve a span's lowest entry nor continuous writes on its origin pin the
  pull.

  **Nothing to decide before upgrading, and no ordering in the roll.** The field
  is defaulted, and an older member sends none. A pull's `from` is never lowered
  for a span. A member on the previous release therefore receives the ordinary
  request and serves what it serves today. It serves nothing inside a span, and
  those entries wait for a member on this release, or for retention. The member
  logs `asking the peer to serve entries this node holds as state below its own
  position` at `INFO` when the spans it names change. On a healthy cluster that
  line should not appear.

## 0.28.1 - 2026-09-15

### Fixed

- **Five walks still ran on tokio's workers, and `/metrics` stalled behind
  them.** ADR-153 moved read scans off the async workers but missed
  `GET …/violations`, both forms of `$lookup`, `describe_collection`'s document
  total (over REST and MCP), and `GET /v1/admin/backup`. Each now runs under the same
  `block_in_place`. The violations route also answers without reading the
  oplog when the collection has no unique index or `?index=` names none of
  them, and otherwise decodes only that collection's violation records rather
  than every retained entry. Before this, a call was measured at about 800 ms
  and several hundred MiB of resident memory on a member retaining a day of
  writes, with `/metrics` stalled for up to 1.3 s under eight concurrent calls.
- **A vector search no longer decodes every vector of the collection before
  searching.** Its check that the collection holds any vectors (the
  `no_vectors` answer) counted all of them on every search; it now stops at
  the first live one, so a search over a large collection gets cheaper by
  that walk. What the check answers is unchanged: a collection whose vectors
  have all been deleted still reads as having none.
- **The divergence check's count walks ran inline on the async runtime.** The
  sync tick's count of the probed collection, and the count a member takes to
  answer a peer's probe, each walked that collection on a tokio worker. Both
  now run under the same `block_in_place` as other walks. On a loaded member
  that is a candidate for the `/metrics` scrape stalls seen under load. The
  tick's count and the version vector it is judged against are now read in one
  read transaction; which collections are compared, and when, is unchanged.
- **A collection drop that gave up on a busy writer left its rows on disk
  until the next restart.** When a chunk of a drop's purge could not take the
  single writer inside the request's budget, it logged a `WARN` and left the
  rest for the next start, and nothing retried it while the node ran. Past
  `storage.tombstone_retention_secs`, only a collection created under the same
  name would have cleared the rows. The retention pass now finishes such a
  purge, logging each collection and its row count before and a line after,
  and keeps the collection tombstone that marks the rows until they are gone.
- **A peer answering windows that move nothing could spend a sync tick's whole
  budget on one contact.** A tick keeps pulling from a peer while each pull
  comes back truncated and budget remains (ADR-157). A broken or hostile peer
  answering with an unexhausted window at or below this member's position was
  pulled from back to back until the interval ran out, every tick. Measured
  against a fake peer on localhost, that was about 14 ms per pull, 145 pulls in
  a two-second tick. A contact now makes at most 128 pulls a tick and resumes
  on the next. Reaching the ceiling is logged at `INFO` with the pulls and
  entries applied, and at `WARN` only when no pull applied anything, which is
  the shape of a peer serving windows that cannot advance.
  Round 0310's real drains fitted 22–23 full windows per five-second tick, so
  ordinary catch-up is unaffected. The cost: a tick that could have pulled more
  than 128 full windows from one peer, about 131,000 entries, leaves the rest to
  the next tick, at most one extra tick per 131,000 entries.

### Documented

- **`docs/mcp.md` states what `initialize` negotiates.** A client naming
  `2025-11-25` or earlier has its version echoed; a later version is answered
  `2025-11-25`, and a client that cannot accept that fails at connect time.
- **The OTLP description of `kimmy.write_lock.held_seconds.drop` no longer says
  a collection drop removes everything in one transaction.** A collection drop
  has purged in chunks since ADR-158, each chunk its own hold; the description
  now matches `operations.md`.
- **`docs/compatibility.md` says a member-at-a-time roll is not evidence that
  mixed versions work together.** The 0.28.0 roll took about 10 s with the
  cluster mixed for 6.8 s, and no sync round crossed versions in that window. A
  release that changes the cluster wire names a deliberate mixed-version test in
  its plan; otherwise the evidence is the version-boundary tests beside the
  protocol, not the roll.

### Dependencies

Versions are as `Cargo.lock` resolves them.

- **`rustls` 0.23.43 → 0.23.45, for RUSTSEC-2026-0285.** The advisory says
  rustls accepted TLS 1.3 handshake messages sent at the wrong encryption
  level. rustls carries both the server's TLS listener and every outbound TLS
  connection (peer sync, embedding providers, the client and CLI), so every
  member should take this release. Nothing about configuration or behaviour on
  a correct handshake changes.
- Patch updates: `rustls-webpki` 0.103.13 → 0.103.15 (with rustls), `chacha20`
  0.10.1 → 0.10.2 (replaces a yanked version, via `foca`).

## 0.28.0 - 2026-09-14

**A minor, and upgrading to it requires reading one entry.** ADR-168 changes
what the divergence check's count half reports, and therefore what
`kimmy_sync_divergent_collections` and the repair counters mean on a cluster
taking writes. The count comparison is now deferred against any member that is
still moving, so on a cluster with continuous writes, a quiet count half no
longer means the counts were compared and matched. It means they were not
compared. The existence half is unaffected. Read the second entry under
*Fixed* before relying on either metric after the upgrade. Nothing on the
wire or on disk is removed or tightened: a snapshot page gains a field that
older members ignore, so a member-at-a-time roll needs no ordering.

The release also carries dependency updates, two of them minor bumps, listed
under *Dependencies*.

### Fixed

- **A snapshot now carries document deletions to a member that holds the
  document.** A member caught up from a peer by snapshot — one that fell behind
  the peer's oplog retention, or one repairing a collection — used to keep any
  document it held that the peer had since deleted, live and writable, on that
  member alone. Completing the snapshot grants coverage of the peer's history, so
  the delete was never replayed to it afterwards. A page now carries the deletes
  in the range it walks, and the receiving member removes the document through
  the same last-writer-wins check a replicated delete goes through: a write newer
  than the delete survives. Mixed-version clusters need no ordering: an older
  member ignores the new field and keeps the previous behaviour until both ends
  of a pair have rolled. See ADR-167.

  **What this does not close.** A member that never held the document records
  nothing, so it carries nothing on: a member that later catches up from it —
  by snapshot or by ordinary replication — can still keep a document the original
  member deleted. More generally, a member caught up by snapshot can serve
  ordinary replication that omits deletes and collection drops it holds only as
  state. When a document survives this way, the divergence check reports that
  collection's document count on the member keeping it. And where a member
  applies such a delete part-way through a catch-up, a member pulling ordinary
  replication from it can be held back from that delete until the member next
  records a write from the delete's origin, or until it takes the delete from
  another member. A delete older than
  `storage.tombstone_retention_secs` on the sending member has no record left to
  carry and does not travel by either route.

- **A member catching up no longer confirms a divergence that is only its own
  lag.** A member taking in a peer's steady writes compared a document count it
  read before pulling them against the peer's count read after, confirmed a
  divergence, and ran a repair that found nothing — on a healthy cluster under an
  ordinary bulk load, holding `kimmy_sync_divergent_collections` above 0 for
  minutes and pushing `kimmy_sync_repair_rounds_total` into the hundreds. The
  count comparison is now deferred while either member trails the other and is
  still catching up; a member whose replication has stopped is still compared by
  its peers once it has stood still for three checked contacts. **The count half
  of the check therefore does not compare against a member that keeps writing** —
  one document at a time is enough — until its writes pause; contacts between
  level members still compare, and the existence half still runs. See ADR-168.

- **An entry a member holds from a snapshot is released when it arrives by
  ordinary replication.** A snapshot document or a carried delete is held out of
  the vector a member advertises until it is known to be history. The release
  that should have happened when the same entry then arrived by replication never
  did, so the member went on withholding it from peers pulling from it and, until
  some unrelated write from the same origin, held a document count that did not
  match what it advertised — enough for the divergence check to confirm a
  difference that was only held state. Arriving in a replication window now
  releases it, with no second change-stream event. See ADR-169.

### Documented

- **A single write behind a bulk load waits for the bulk's fsync.** Under
  `storage.durability = durable` a commit fsyncs inside its hold on the single
  writer, and a bulk insert is one commit, so a concurrent single write queues
  behind the whole bulk's flush; measured, single-write p50 roughly tripled
  under back-to-back bulks of 100 on one member. `operations.md#capacity` now
  says so, and what `coalesced` does and does not change: the same no-loss
  promise and a shared fsync for concurrent writers, but up to one coalescing
  window added per write, a slower lone writer, and a shared flush that still
  holds the writer.

### Dependencies

Versions are as `Cargo.lock` resolves them.

- **`rmcp` 3.1.4 → 3.2.0, a minor bump (MCP server).** One observable change
  on the MCP endpoint: an `initialize` request naming `protocolVersion`
  `2026-07-28` or later used to have that version echoed back, and is now
  answered with `2025-11-25`, the newest version that still has an
  `initialize` handshake. A client naming `2025-11-25` or earlier sees no
  difference. A client that cannot accept the answered version fails visibly
  at connect time, not quietly later. The rmcp release also allows concurrent
  streamable HTTP requests; no difference is expected for KimmyDB's stateless,
  JSON-response endpoint. Both statements come from reading the dependency's
  source, not from testing, and no KimmyDB test pins the negotiated version
  yet.
- **`jsonschema` 0.52.1 → 0.55.1, a minor bump.** Test-only: it validates
  KimmyDB's own responses against its OpenAPI document in the test suite and
  is not part of the shipped build, so request validation and error messages
  are unaffected.
- Patch updates: `rmcp-macros` 3.1.4 → 3.3.0 (compile-time only),
  `hickory-resolver`, `hickory-proto` and `hickory-net` 0.26.1 → 0.26.3,
  `tokio-rustls` 0.26.4 → 0.26.5, `toml` 1.1.4 → 1.1.6.
- CI only: `taiki-e/install-action` updated in the GitHub Actions workflows.

## 0.27.1 - 2026-09-12

### Documented

- **A stored `Decimal128` is matched wrongly by a numeric filter, and `$ne` can
  never exclude it.** Every path that puts a `Decimal128` *in a query* already
  refuses it. The value *in a document* was never covered: a filter whose
  operand is an ordinary number still compares against it, and that comparison
  answers **equal — to every number**. So such a document matches `$eq`, `$gte`,
  `$lte` and `$in` against any number, fails `$gt` and `$lt`, and — the one that
  bites — **is never excluded by `$ne`**, so it cannot be filtered out the
  ordinary way.

  Nothing changes in this release except that the behaviour is now written down,
  with the full matrix, in `query-language.md` and `key-encoding.md`. **It is
  documented as a known defect, not as the contract**: the intended behaviour is
  for a stored `Decimal128` to have a real position among the numbers, and
  giving it one means exact decimal-to-binary comparison that deserves its own
  release rather than riding this one. Until then, do not store a `Decimal128`
  in a field you filter on numerically; `$type: "decimal"` and `$exists` still
  find the ones you have.

- **A snapshot does not carry document deletions, and that is now recorded as a
  known defect.** A node caught up by snapshot keeps any document it held that
  the sender had since deleted — the page carries live documents only, and
  completing the snapshot grants coverage of the sender's history, so the
  deletion is never replayed to it afterwards. Nothing changes in this release
  except that it is written down, in ADR-162's residual, along with why the
  divergence check can still see it: the document counts disagree. Two comments
  in the source claimed the opposite — that deletions travel, and that skipping
  them is safe — and have been corrected (ADR-166).

### Fixed

- **A whole-database snapshot page could destroy a collection on the receiver
  that its sender had never dropped — permanently.** A page carries the
  sender's collection tombstones so it can convey absence, and the receiver
  applied each one after a single check: is this stamp below the incarnation
  standing here. A stamp far enough in the future is below nothing, so one
  malformed entry took an arbitrary collection — including one the sender held
  live on the same page, or one it had never heard of. Nothing reported it, no
  stamp the cluster can mint recreated the name afterwards, the tombstone was
  never collected, and the victim re-broadcast it on every page it served.

  A receiver now honours a denial only where the sender's own advertised
  coverage names its stamp — a legitimate tombstone always is, because the
  sender absorbed the drop in position — and logs and ignores the rest
  (ADR-163). **This needs no misbehaving peer:** the clock has no drift clamp,
  so a node with a misconfigured wall clock mints such stamps through ordinary
  code and pulls the peers it talks to up to them. The feature is new in this
  release and unreleased, so no deployed cluster was exposed.

- **A node catching up by snapshot burned minutes of CPU deciding that pages
  had nothing to do.** Every page of a whole-database snapshot carries the
  sender's collection tombstones, and the receiver looked each one up with a
  full scan of its collection table — once per tombstone, per page. At 600
  tombstones against 600 collections a page with **nothing to do** cost 161 ms;
  it is now 0.5 ms, and no longer grows with the product of the two (ADR-164).
  The effect fell on the node least able to take it, since a node taking a
  whole-database snapshot is the one that had fallen behind.

- **A repair of one collection threw away a whole-database snapshot's resume
  point.** Where a snapshot pull stands is now persisted so a restart resumes
  it, but the record was keyed by peer while the pull it belonged to was only
  named inside it. A scoped repair finishing against the same peer cleared the
  row, and a catch-up thousands of pages in began again at page one. The pairing
  is the common one, not a corner: a node far enough behind to need a snapshot
  is the node whose divergence check is firing repairs at that same peer. A pull
  now clears only a record of its own, and a repair does not take a
  whole-database pull's place (ADR-165). Bookkeeping only — the pages already
  applied stayed applied.

- **The backup route's own documentation said it streams. It does not.**
  `openapi.yaml` summarised `GET /v1/admin/backup` as *"Stream a consistent
  backup"*, while the route builds the whole backup in a `Vec<u8>` before
  sending any of it — and `operations.md` said so correctly all along. The two
  contradicted each other on **exactly the property that decides the memory
  cost**: peak resident memory on the member is the size of the finished backup
  on top of everything else it is holding, and the request is what fails if that
  does not fit. Round 0270 measured one taking 97% of a member's 2 GiB limit.

  No behaviour changes. What changes is that both documents now say the same
  thing, and both say what it costs and what to watch
  (`kimmy_process_resident_peak_bytes`, which is latched — a five-second sampler
  will miss the spike).

- **`check-config` printed `cluster.cluster_secret` in clear.** Every other
  secret — `auth.root_password`, `auth.jwt_secret`, `auth.jwt_previous_secret` —
  was redacted; this one was not, and `check-config` output is meant to be read
  by a person: in a terminal, in CI output, pasted into a bug report. Anyone who
  read it could join the cluster as a peer and be served every document in it.

  It is redacted now, **and `<redacted>` is refused as a secret** wherever a
  placeholder is. That second half is what makes the first safe: pasting
  `check-config` output back into a config file must fail at startup rather than
  run the node with the placeholder, and `cluster_secret` has no minimum length
  to catch it the way `jwt_secret` incidentally did.

- **A node with OIDC configured told operators to run a flag that does not
  exist.** Starting with protected resource metadata published, `kimmyd`
  printed that `kimmy login --oidc --url ...` needs no other configuration.
  `kimmy login` has no `--oidc` flag — it federates by default — so the
  suggested command fails to parse. It now prints `kimmy login --url ...`.

- **`kimmy_sync_ddl_declined_total` rose on a healthy cluster, and its own
  diagnostic then sent you looking for a problem that was not there.** The
  counter is read as *"this member is holding an index its peers have dropped"*,
  and `operations.md` told whoever saw it rise to look for a member whose clock
  ran ahead. But two different things reached that branch, and only one of them
  is news: a drop re-served past the recreation it preceded is the rule working
  correctly, and it was being counted alongside the case worth investigating.
  Round 0270 reproduced the rise deterministically over three iterations.

  A member that applied a drop when the drop was current holds a tombstone
  proving it, so the replay is now recognised and **not** counted — it is logged
  at `debug` instead. What is still counted is a drop the member has never seen,
  which is the case the diagnostic was written for. **No data outcome changes**:
  the drop was declined before and is declined now, and the index standing under
  the name is untouched either way.

- **A collection you dropped no longer survives on a member that catches up
  from far behind.** 0.27.0's release notes recorded one route as not closed:
  a whole-database snapshot — what a member below a peer's retention horizon
  pulls — carried no collection drops, so a member that took one kept a
  collection the sender had deleted, live and writable, with nothing reporting
  the disagreement. Completing the snapshot also granted that member coverage
  of the sender's history, so the drop it never applied was not served to it
  afterwards either: the collection stayed, indefinitely, on one member alone.

  **That route is now closed.** Every page of a whole-database snapshot carries
  the sender's collection tombstones, and the receiver applies each through the
  same incarnation check the rest of the drop machinery uses — so a collection
  recreated after a drop is not destroyed by the headstone of the life before
  it.

  **Nothing to decide before upgrading, and no stop in the roll.** The field is
  defaulted: a member that has not rolled yet sends no denials and ignores the
  ones it receives, so a pair keeps the previous behaviour until both ends have
  rolled and gains the fix the moment they have.

  **Two limits, unchanged and worth knowing.** A collection the sender never
  held at all is not denied — there is nothing to deny it with — and a tombstone
  that has aged past `tombstone_retention_secs` on the sender is gone and cannot
  be carried. As ever, that setting must exceed the longest partition you intend
  to survive. See ADR-162.

- **A restart part-way through a snapshot no longer claims coverage the node
  does not have.** A snapshot document is applied as *state*, out of stamp
  order, and deliberately looks like an ordinary replicated write once it is in
  the oplog — so `Engine::open`, rebuilding the version vector from the oplog,
  could not tell it from history and raised the node's position over it. A
  member restarted mid-repair came back up advertising that it could serve a
  contiguous window it had never seen, and a peer catching up from it would
  have been served a silent gap.

  Such entries are now recorded in a node-local table and skipped by the
  open-time rebuild. Nothing on the wire changes and no negotiation is needed;
  a peer running an older build is unaffected.

  Two consequences worth knowing. A member that took documents from a snapshot
  that **never completed** will not offer that range to a peer until the
  snapshot finishes — the peer is sent state instead of history, which is the
  designed fallback, and the member does not re-request anything in a loop. And
  a backup taken **while a snapshot was running** does not carry the table, so
  a node restored from one behaves as it did before this fix; a backup of a
  settled member has nothing to carry. See ADR-160.

- **A sync round that ran out of time no longer reports itself as a malformed
  frame.** Four bounded waits — the handshake (twice), a push, and a whole sync
  round — mapped a timeout onto `malformed frame: … timed out`, so round 0270
  logged `malformed frame: sync round timed out`. The two conditions send an
  operator to opposite places: a malformed frame is a wire problem, meaning
  peer builds, version skew and capability negotiation, while a timeout means
  load, a stalled disk, a saturated link or a wedged peer — none of which is
  visible in a frame. They are now a distinct error, and a timeout says only
  that it timed out.

  `kimmy_sync_failures_total` counts a failed round whatever the cause, as
  before; what changes is the line beside it.

### Changed

- **A snapshot interrupted by a restart now resumes where it left off.** A
  snapshot that does not fit one round already resumed across rounds, but the
  progress lived only in memory — so a member restarted part-way through a large
  transfer began again at page one and re-sent everything it had already applied.
  It is now recorded, in the page's own transaction, so a snapshot still costs no
  commit of bookkeeping.

  The bound, exactly: a restart resumes at **the last page that wrote
  something**. Pages that were no-ops are re-pulled, and they are cheap to redo
  precisely because they wrote nothing. A node **restored from a backup** starts
  any in-flight snapshot again rather than resuming it — a restore is already a
  full rebuild, and this is a cost of the same kind. See ADR-161.

## 0.27.0 - 2026-09-09

0.26.1 was never tagged; 0.27.0 shipped its content the same day, folded in below.

### Added

- **The writer hold now says what held it.** `kimmy_write_lock_held_seconds{holder}`
  is a histogram of how long each transaction held the single writer, split by
  what it was doing: `write`, `bulk`, `ddl`, `index_build`, `drop`,
  `replication`, `repair`, `retention`, `expiry`, `embedding`, `durability`,
  `rewind`. `kimmy_write_lock_wait_seconds` has always counted the *effect* — a
  hold shows there on every other write that queues behind it — and
  `kimmy_write_lock_held_seconds_max` gives one number about one moment with no
  name attached, so a retention pass, a replicated batch, a collection drop and
  an ordinary client write were one undifferentiated fact. On a three-member
  test cluster, a sustained-load round left roughly 11,900 writes having waited
  more than five seconds and eighteen transactions having held the writer for
  more than five seconds, and nothing on the page or in the log could say which
  of the twelve those eighteen were. Each holder's total time and hold count are
  on the OTLP bridge as `kimmy.write_lock.held_seconds.<holder>` and
  `kimmy.write_lock.holds.<holder>`; the buckets stay on `/metrics` alone, with
  the other two histograms and for the same reason. The `5`-second bucket is the
  threshold the existing `WARN` fires at, so a hold counted above it has a log
  line naming the same holder — and that line now names a holder the write path
  declares rather than whatever tracing span happened to be current, which for
  every client operation was the single word `db.operation` and for every
  background pass was `none`. The since-start maximum and the `WARN` itself are
  unchanged ([ADR-159](docs/decisions.md) has the holders, the buckets and why
  a hold is attributed to the work rather than to who asked for it).

  **Nothing to decide before upgrading.** One new `/metrics` series and no
  removals, no HTTP shape changed, no protocol field added. A dashboard or scrape
  config built on the three existing writer series is untouched.

### Changed

- **Dropping a collection no longer stops every other write on the member.**
  A drop removed the whole collection in one write transaction, and redb has a
  single writer: measured on a three-member cluster, 62 seconds for 261,000
  small documents and 238 seconds for a 12,829-row vector shadow, for the whole
  of which every client write on that member queued and, past
  `server.request_timeout_secs`, was refused. The same round saw members
  briefly leave the cluster during a large drop and one member's version
  endpoint take eight seconds while its container was healthy. A drop is now
  two stages: one short transaction removes the definition, records the
  tombstone and mints the entry, and everything the collection held is removed
  after it a thousand rows per commit — the vector shadow in the same chunks —
  with the writer released between them. The drop still takes as long as it
  takes, and now only its own caller waits for it
  ([ADR-158](docs/decisions.md)).

  **What a client sees is unchanged, deliberately.** The tombstone and the
  removal of the definition are the drop's *first* commit, so from that instant
  the collection is gone to every reader and every peer — not listed, not
  served, not reported by the divergence check, and not brought back by a
  repair from a member that has not applied the drop yet. There is no window in
  which it reads as intact and missing most of its documents, which would have
  been a count divergence, a repair, and the collection back: the state
  [ADR-155](docs/decisions.md) was written about. `DELETE` still answers when
  the removal is finished, so size a client timeout for a large drop and issue
  it once — a retry answers `{"dropped": false}` for a drop already under way.

  **Nothing to do before or after upgrading.** No wire field, no message, no
  HTTP shape and no new `/metrics` series. A member restarted part-way through
  a drop finishes the removal at its next start, **before it binds** — so that
  start can take up to what was left of the drop, and it now logs the
  collections it owes and their row counts before it begins rather than only
  when it ends. The drop itself was durable and replicated before the first row
  went. On a member that stays up, a `WARN` saying a chunk of a drop gave up
  waiting for the single writer means the collection is dropped and the rows
  are removed at the next start — provided the collection tombstone outlives
  the process, since that is what the start reads to find them; past
  `storage.tombstone_retention_secs` the rows are unreachable disk rather than
  data, cleared only by a collection created under the same name. Like every
  wait of that length, the `WARN` is a member whose writer is held for longer
  than a request is allowed to take.

- **A sync tick drains what it can from a peer instead of one batch per
  interval.** A member more than 1,024 entries behind used to pull one batch
  per peer per `cluster.sync_interval_secs` and sit idle until the next tick,
  which capped catch-up near 205 entries a second per peer whatever the wire
  or the writer could do: a sustained-ingest round left three members some
  250,000 documents apart and took about seventy minutes to drain. A tick now
  keeps pulling from a peer while the pull before it came back full at the
  cap, round-robin across the peers it contacted, until every pull comes back
  short of the cap or the tick has spent its own interval. The batch cap and
  the frame limit are unchanged — raising them would only move the work into a
  longer hold on the single writer — and neither is the interval, which is now
  what bounds a tick's own length rather than what bounds a drain: another
  pull is started only when the pull before it would have fitted in what is
  left of the interval, so a draining tick stops short of its own period
  instead of one pull past it, and ADR-154's overrun `WARN` goes on meaning a
  tick that was stuck rather than a tick that was busy
  ([ADR-157](docs/decisions.md)).

  **The divergence counters keep their meanings, and one reading gets deeper.**
  `kimmy_sync_divergence_checks_total` is still one `ran` or one `skipped` per
  peer per tick, decided by the tick's *last* pull at that peer: short of the
  cap means the check ran on it, out of budget while still truncated means one
  skip. The pulls in between move neither counter. So a rising `skipped` now
  means a backlog that outlasted a whole tick's worth of pulls rather than one
  pull — a strictly deeper backlog than before — and the check comes back as
  soon as the backlog drains rather than after it. Failures are untouched: a
  failed pull ends the tick's contact with that peer, backs it off as before,
  and is never retried inside the tick. The `merged from peer` line and the
  `cluster.sync` span are now one per peer per tick, with `pulls` on the line
  saying how many the tick made, so a drain reads as one line rather than a
  dozen; `kimmy_sync_repair_rounds_total` counts those pulls, so its rate
  reads higher during a drain. ADR-148's repair cooldown is counted per
  contact rather than per pull, so "sixty rounds" is still the five minutes
  its constant is argued in. No new `/metrics` series, nothing on the wire,
  and nothing to decide before upgrading.

- **A release ships Linux archives only, and the Homebrew tap stops
  updating.** `aarch64-apple-darwin` is paused, so a tag attaches no macOS
  archives and no bills of materials for them, and no formula is generated or
  pushed to `titusai-io/homebrew-tap` — a formula built from a release with no
  macOS binary pins Linux musl archives and installs nothing a Mac can run,
  which is worse than publishing none. Unchanged: `kimmyd` and `kimmy` for
  `x86_64-unknown-linux-musl` and `aarch64-unknown-linux-musl`, each with its
  checksum and its CycloneDX bill, `source.tar.gz`, and the multi-arch
  container image at `ghcr.io/titusai-io/kimmydb` — the image is built from
  those Linux archives, so it is exactly what it was. On a Mac,
  `cargo install --git https://github.com/titusai-io/kimmydb kimmy-cli` builds
  the CLI and the container image runs the server; `brew install
  titusai-io/tap/kimmy` still resolves, but to the last version that published
  a formula, and it will not move while this holds. The build is paused rather
  than retired ([ADR-156](docs/decisions.md) has the measurements and exactly
  how to bring it back).

### Fixed

- **A dropped collection came back from a peer that had not applied the drop
  yet, with all its documents.** On a converged three-member cluster a database
  drop answered `200 {"dropped": true}` and, minutes later, its collection was
  back on all three members holding all 48,128 documents — twice, the second
  time as the repair of the first. Nothing failed: no round, no handshake, and
  `kimmy_replication_lag_seconds` at 0 on every member throughout. A drop
  replicates as a change like any other, and while one was in flight the
  cross-member divergence check read a peer that had not applied it yet as
  divergent — which it is not, it is behind — so anti-entropy "repaired" the
  difference by bringing the collection back and re-seeding it onto the members
  that had it right. The collection tombstones that would have stopped it were
  on every member the whole time: the replication entries path consulted them,
  and the divergence check and the snapshot repair, written beside that path,
  never did. Both do now, through the same predicates that path uses, so a drop
  applied on one member is not undone by the machinery that converges the
  cluster ([ADR-155](docs/decisions.md) has the rules and what they cost).

  **Nothing to decide before upgrading, and no stop in the roll.** The two new
  protocol fields are defaulted, and the drop a repair's snapshot now carries on
  every page rather than the first alone adds no field at all — a page has
  carried an optional drop stamp since 0.26.0, and only when a sender fills it
  changed. No new `/metrics` series, no HTTP shape changed. While a roll is in
  progress, a member not yet upgraded names no incarnation for what it holds and
  is read as holding the incarnation its peer dropped, so a collection genuinely
  recreated on it, whose creation has aged out of its oplog, is not pulled back
  by the check until the roll finishes or the tombstone expires — the ordinary
  recreation is unaffected, arriving by the entries path as before. And such a
  member part-way through a repair ignores a drop for a collection it still
  holds, as it always did, so that half closes for a pair only once both ends
  have rolled; it gains nothing there and loses nothing.

  **One route is not closed, and it is worth a check after any member catches up
  from far behind.** A whole-database snapshot — what a member below a peer's
  retention horizon pulls — carries no collection drops, and completing one
  grants that member coverage of the sender's history, so the drop it never
  applied is not served to it afterwards either. It keeps the collection, live
  and writable, and nothing reports the disagreement, because a member's own
  check only reports collections a *peer* holds and it does not. The members
  that applied the drop no longer pull it straight back, which was the
  re-seeding half of the finding — but when their tombstones expire the check
  reports the collection again and repairs it from the member still holding it.
  So compare the collection list of any member that logs `behind the peer's
  retention horizon; falling back to a snapshot` against a member that stayed up,
  and drop anything only it holds. That warning marks one of the two ways in, and
  the `caught up from a snapshot` line after it is logged for a one-collection
  repair too, so check on suspicion as well for a member that has been repairing
  against a peer over many rounds: a repair that falls back to the whole database
  reaches the same state and nothing names it.

## 0.26.0 - 2026-09-08

### Fixed

- **A retention pass no longer holds the single writer for a walk of the
  database, and passes no longer run back to back.** Every
  `storage.gc_interval_secs` the pass collected expired oplog entries and
  tombstones by walking the *whole* oplog table and then the *whole* document
  table inside write transactions — at the default retention of a day, a walk
  that removed nothing, logged nothing, and still read every page of both
  tables while every other write on the node waited. On a member whose
  container had no page-cache room for its file, one pass took longer than the
  interval, the scheduler fired the missed tick at once, and the writer was
  held almost continuously: single-document writes timed out for over an hour
  on two of three members while reads stayed under a second and not one line
  was logged ([ADR-151](docs/decisions.md)). The oplog is now collected by key
  range, so nothing past the expired prefix is read; tombstones are found by a
  scan under a read transaction that visits at most 100,000 documents per pass
  and resumes where it stopped; both are removed in chunks of 1,000 per commit
  with the writer released between chunks; a pass that overruns the interval
  is followed by the next a full interval later, and is logged at `WARN`.
- **A write that cannot take the storage writer inside
  `server.request_timeout_secs` is refused with the documented `503 timeout`
  (retry: `wait`) instead of hanging for as long as the writer is held.** The
  request timeout could not do this on its own: a handler blocked waiting for
  the writer never yields, so the deadline was only seen once the wait ended,
  and a client saw a transport timeout with nothing logged. The wait itself is
  now bounded to the request timeout on the request path; replication,
  retention, TTL and the embedding worker wait as long as it takes, as before.
  Writers now queue with eventual fairness, so a path that takes and releases
  the writer in a tight loop hands it over rather than winning every time.
- **A snapshot repair now completes on a large database: it pulls the one
  collection it was planned for, applies a page per commit, and resumes
  across rounds from the last page applied.** A repair planned for one
  divergent collection pulled the peer's *whole* database, one write
  transaction per document, inside the 30-second round timeout — and a
  snapshot that could not finish in 30 s was cut off mid-page and started
  again from page one on the next round, three times, then cooled down for
  five minutes and was planned again. On a three-member test cluster one
  member spent 108 repair rounds in six minutes with its lag still growing
  ([ADR-152](docs/decisions.md)). A snapshot is now scoped to the collection
  being repaired (`AskSnapshot` carries the collection; a peer on an earlier
  release ignores it and serves the whole database, so a rolling upgrade
  needs no stop), every page is one transaction — none at all for a page the
  member already holds — and where the pull stands is kept between rounds, so
  a round that runs out of budget leaves its pages applied and the next round
  continues from its cursor; only three rounds that apply *no* page abandon a
  repair. The whole-database snapshot a member below a peer's retention
  horizon pulls resumes the same way. Two rules changed with it, on purpose:
  the coverage a completed snapshot grants is the peer's vector as served
  with its *first* page, and a snapshot's documents no longer move the
  receiver's version vectors as they land — the previous form could carry the
  receiver's position past a document the peer wrote behind the cursor while
  the snapshot ran, which nothing then re-served. One residual is recorded
  rather than closed: a member restarted *during* a multi-round snapshot
  forgets where it stood and, on opening, re-derives its position from the
  snapshot documents it already holds, which can carry it past the un-walked
  remainder (on a repair, past the stopped window too) — narrower than
  before, when a timed-out snapshot left the same state on every round, and
  the subject of a separate decision. A snapshot of a collection
  the peer has since dropped carries the drop, so a member stopped at entries
  for it records the tombstone rather than stopping forever. The round logs
  one `INFO` line when it leaves a snapshot to resume, with pages, documents
  and the cursor.

- **`kimmy_sync_divergence_check_age_seconds` is computed when it is read,
  so a stuck anti-entropy loop cannot freeze it.** The age exists to say
  that `kimmy_sync_divergent_collections` is serving a stale reading, but it
  was computed by the loop at the end of each tick and pushed with the gauge
  — so a loop whose tick did not end froze the age with everything else. On
  the three-member cluster above, the two members whose loops waited on the
  writer for over an hour read the same age on every scrape, `ran` flat,
  nothing failing and nothing backed off, while one of them fell some 30,000
  documents behind with the gauge at 0; the documented alert on the age
  never crossed its threshold. The loop now reports the instant of the last
  check and every scrape and OTLP export subtracts it from its own clock, so
  the age rises through a stuck tick exactly as it rises through a run of
  failed rounds. Every documented reading holds: 0 before the first check
  beside `ran` at 0, reset by a check, unmoved by a failed round. A sync
  tick that took longer than `cluster.sync_interval_secs` is logged at
  `WARN` when it ends, and is followed by one tick at once and then the
  next a full interval later, rather than by a burst of every tick it
  missed — an hour-long tick at the default interval used to be followed by
  some 720 rounds fired back to back; the discovery ticker gets the same
  treatment
  ([ADR-154](docs/decisions.md)).
- **A read that walks a collection or an index range no longer holds an
  async worker while it walks, so `/metrics`, `/healthz`, `/v1/version` and
  small reads keep answering while a node is saturated with scans.** `find`,
  `count` and `aggregate` ran their scan inline on a tokio worker, and a scan
  never yields: with as many scans in flight as the runtime has workers (one
  per core), nothing else on the node ran — not a scrape, not a one-document
  `find`, not the request timeout that should have abandoned the request. In
  a load round, seventeen scrapes of `/metrics` across a three-member test
  cluster failed exactly while sixty-four clients counted a 30,000-document
  collection. Reproduced on a two-worker runtime over 300,000 documents: ten
  of fourteen scrapes past a 5 s timeout, and `/v1/version` and a
  `limit: 1` `find` failed the same way. The walk now runs under the same
  `block_in_place` the writer's wait already uses, so the worker hands its
  queue to another thread first; the same cell afterwards answered every
  scrape in 0.8 ms at the median, and `count` throughput was unchanged on a
  runtime with spare workers and rose 8.7 → 21.3 requests/s on one without
  ([ADR-153](docs/decisions.md)). Reads by `_id` are unchanged: a primary-key
  probe is one page and stays on the worker.
- **Opening a database no longer walks the whole oplog twice to decide that
  its arrival index is current.** The check compared the two tables' lengths
  by iterating each to its end, so every start read the entire oplog and the
  entire index through the page cache before the node served a request — at a
  4 GiB file, seconds of disk reads at start and a page cache already full of
  oplog pages by the time the first client arrived. It now reads the length
  redb keeps in each table's header. A third walk at open, the one that
  raises the version vector over the oplog, remains and is recorded in
  [ADR-153](docs/decisions.md) with the measurement.

### Added

- **The wait for the single writer is measured.** `kimmy_write_lock_wait_seconds`
  is a histogram of how long each write transaction waited before it could
  begin — the part of a write's latency that is not its own work, which
  nothing else on `/metrics` separated out; `kimmy_write_lock_wait_timeouts_total`
  counts the writes refused for waiting past their budget; and
  `kimmy_write_lock_held_seconds_max` is the longest any one transaction has
  held the writer since start. A transaction that holds the writer longer than
  five seconds is logged at `WARN` when it lets go, naming the operation it ran
  under. The two summaries are on the OTLP bridge; the histogram is a
  synchronous instrument and stays off it with the latency histogram, for the
  reason recorded there.

## 0.25.1 - 2026-09-08

### Fixed

- **A `find` page now holds what it returns.** The projection was applied to
  the page after it was assembled, so a read that asked for `{"_id": 1}` still
  held every stored document of the page while it built the answer — and a
  sorted read held them for the whole `skip + limit` window. Over a collection
  of large documents that is the difference between a list of ids and
  gigabytes: a vector chunk's embedding is `dim × 8` bytes stored and about
  fourteen times that decoded, so one `limit: 10000` page over a `__vectors`
  shadow collection at 4,096 dimensions took a member from 690 MiB to 2,034
  MiB of a 2,048 MiB limit and ended it. The projection is now applied where
  each match is visited, and the sort window holds each match's sort keys and
  its projected document instead of the stored one. Pages, cursors, sort order
  and refusals are unchanged — including a walk whose projection drops `_id`,
  whose cursor is now taken from the scan rather than from the projected page.
  Measured under a counting allocator, a 1,000-document page of ids fell from
  438.7 MiB held to 1.3 MiB ([ADR-150](docs/decisions.md)). Reading a vector
  shadow collection is worth projecting and paging;
  [Vectors](docs/vectors.md#what-a-page-over-the-shadow-collection-costs) has
  the arithmetic.

- **The metrics table in the operations guide is now held to what `/metrics`
  actually renders.** The section promises that every series the endpoint
  exposes has a row, and nothing in this repository checked it. It has been
  wrong once: fourteen series were exposed with no row until the 0.20.0 test
  round found them, a release after the last of them shipped, which is a
  release in which nobody could have built a dashboard on the embedding
  worker, the webhook block or either TTL counter without reading the source.
  Every series since has landed with its row in the same commit
  ([ADR-145](docs/decisions.md), [ADR-147](docs/decisions.md),
  [ADR-148](docs/decisions.md) each did), but nothing required it. A test now
  compares the rendered exposition against the table in both directions — a
  series with no row fails, a row with no series fails — and requires every
  label key a series carries to be named in its row, so a dimension you could
  split on cannot go unpublished. It reads label keys and not their values, so
  the values a row enumerates are still prose. The table is complete and
  correct today; what was missing was anything that would notice when it
  stopped being.

### Documentation

- **The query-language page no longer says a `$expr` literal is refused with
  the filter message.** It listed "a literal anywhere in a `$expr`
  expression" among the positions refused as *cannot be compared in a
  filter*; the server hands `$expr` to the expression parser, so the refusal
  is *a Decimal128 literal is not supported in an expression*, which the HTTP
  API and aggregation pages already said. The sentence now says so and points
  at them. Found by the 0.25.0 test round's Decimal128 cases, which assert
  the message and not only the status.

## 0.25.0 - 2026-09-07

### Changed

- **The vector-index consumer reconciles a replicated drop with one keyed
  read rather than two walks of the catalogue.** A drop entry carries the
  dropped collection's database and name, and the graph a drop strands is
  keyed by the shadow collection whose id derives from that name, so the
  consumer now reads that one row instead of scanning every database twice
  per entry. On a node holding thousands of collections, that scanning was
  what let a `drop_database` push the consumer behind the change feed and
  into a full reconciliation. The reconciliation itself, and the startup
  snapshot sweep, now list the catalogue in one read transaction rather than
  one per database.

### Fixed

- **A replica could witness a run of documents it was never served, and no
  round, counter or gauge said so.** A three-member cluster finished a bulk
  load holding 142,026 / 142,026 / 141,746 documents in one collection: one
  member was missing 280 documents, in three contiguous runs of one member's
  writes, and stayed missing them through two hours of anti-entropy, a hard
  kill, a restart and a full rolling restart. No sync round failed, no
  connection failed, no schema change was refused, and
  `kimmy_replication_lag_seconds` read 0 on every member throughout — a hole
  in a member's *position* reads as perfect health, by construction, because
  the position is what the gauge is measured from.

  Two things caused it, and both are fixed. A peer answers "what do you
  hold" and "give me your entries" in two separate reads and keeps
  replicating in between; under load that gap is seconds, and an entry the
  peer appended in it arrives in the window *above* the vector the peer
  advertised. Absorbing it raised the receiver's position for that entry's
  origin over everything of that origin between where the receiver really
  stood and where the window began — which the window never carried, and
  which nothing asks for again. A window is now trusted only as far as the
  vector that introduced it: entries above it are left, and the next window
  carries them. Separately, several write paths minted an entry's stamp
  *before* waiting for the storage writer, so under a long writer queue an
  entry could commit below entries already served to a peer; every path now
  mints inside the transaction that carries the entry, which is what makes a
  member's advertised vector a promise its own oplog keeps.

  A third hole is closed with them: a replicated document for a collection
  this member has no record of — it neither holds the collection nor a
  tombstone for it — was counted and skipped for good. It is now left: the
  batch stops at it, nothing past it is witnessed, the window is re-served,
  and the member pulls a snapshot from the peer to bring the collection,
  because unlike a schema change this member cannot apply, that entry
  succeeds the moment the collection arrives. A collection this member
  *dropped* is history as it always was, whichever way the stamps fall — so
  an ordinary concurrent drop-and-write costs one superseded entry and
  stops nothing. The warning names the collection, which it did not
  ([ADR-148](docs/decisions.md)).

- **A confirmed divergence is now repaired, not only reported.**
  `kimmy_sync_divergent_collections` correctly read 1 on all three members
  of the cluster above and nothing acted on it: anti-entropy went on asking
  from a position already past the missing documents. A collection the
  cross-member check confirms against a peer is now re-served from that
  collection's creation on the next round with that peer, window by window
  until one reaches the peer's tail — or pulled as a snapshot when this
  member does not hold the collection at all. This is also what repairs a
  member upgraded into this release while already holding a hole: the check
  finds it, the repair closes it, and the gauge returns to 0. A repaired
  collection is not repaired again until the check reports it clear or five
  minutes of rounds have passed.

  What it does not reach, said plainly: the check compares this member against
  a peer, so a run of documents missing on *two* of three members leaves all
  three counts agreeing — the gauge stays at 0, nothing is repaired, and the
  cluster reads as converged. If you have independent reason to suspect a
  loss, compare the members' counts directly; that case still needs a restore
  or a re-seed ([ADR-148](docs/decisions.md)).

- **A dropped collection now takes its vector index with it, and a snapshot
  can no longer outlive the collection it describes.** Dropping a collection
  or a database removed the documents and the vectors, but nothing told the
  index cache, so the HNSW graph built over those vectors stayed in memory and
  its snapshot stayed on disk for the life of the process — for data that no
  longer existed. The graph is keyed by the shadow collection that holds the
  vectors, and that shadow is removed in the same transaction as its parent,
  so after the drop there was no id left to forget it under. A member with no
  user data at all was seen holding 353 MiB of resident graphs and 280 MiB of
  snapshots twelve hours after the last collection had been dropped, stable
  rather than draining, against peers reporting a cache of zero. Both drops now
  resolve the shadows beforehand and forget them afterwards, a database drop
  forgetting every vector-enabled collection it removes rather than one.

  **The replicated half is closed too, and it is the half that showed on a
  cluster.** A drop that arrives from a peer is applied by the sync path, which
  runs no route, so only the member the request was typed at forgot anything
  and every other member kept the graph — which is why the member that had
  owned the vectors was the one carrying the memory. Each node now runs a
  consumer over the change feed it already publishes, alongside the one that
  keeps token state honest. It reads committed entries only and cannot affect
  what a sync round applies, witnesses or reports. A drop reaches it as
  history rather than as news, so it treats the entry as a question — is this
  collection still here? — and forgets nothing that is.

  **A recreated collection no longer inherits its predecessor's graph.** A
  collection id is derived from its name, so a name dropped and used again gets
  the same id, the same cache key and the same snapshot path. An orphaned
  snapshot sitting there was adopted on the new collection's first search, and
  nothing about its shape gave it away: same metric, same width, and if the
  vector counts happened to agree it was adopted as *fresh* — serving until a
  vector write bumped the generation, which on a collection that is only read
  is indefinitely, and again after every restart. The resident graph had the
  same hole and a wider one: the generation counter is keyed by the derived id
  and only ever counts up, so a recreated collection with nothing written to it
  yet matched the entry its predecessor left behind, and the staleness window
  never opened because nothing looked stale. No wrong data could come of
  either, because scores are recomputed from the stored vectors and candidates
  are resolved against the live collection; but recall was not merely reduced,
  and where the recreated collection used different document ids **every
  candidate resolved to nothing and search returned empty over thousands of
  live vectors**. A graph now records the incarnation it was built for, on disk
  and in memory, and is refused when that does not match — exactly as a
  snapshot from a different metric or width already was. This also covers the
  case no consumer can: a node that resyncs past the oplog horizon never sees
  the drop entry at all.

  **Snapshot format 2.** Because the incarnation is a new field, every snapshot
  written by an earlier build is refused and rebuilt on the first search that
  wants it — the ordinary cost of a format change. And because a format
  mismatch is only noticed when something opens the directory, which never
  happens for a collection nobody recreates, each node now sweeps its `hnsw/`
  directory once at startup and removes snapshots it holds no collection for —
  including the staging directory a build interrupted by a crash leaves behind,
  which nothing else would ever clear. A name it cannot read as a collection id
  is logged and left alone.
  **Upgrading therefore disposes of snapshots stranded by earlier drops**, at
  the cost of one rebuild per collection on its next search.

  **Storing vectors for a document no longer discards the collection's graph.**
  `PUT .../docs/{id}/vectors` and its delete dropped the cached graph and, with
  it, the snapshot — once per document written. The write already bumps the
  collection's vector generation, which is what the search path reads to notice
  it and is all the embedding worker does for the identical write, so the BYO
  path now behaves as the worker path and as [Vectors](docs/vectors.md)
  describes. Keeping the snapshot exposed an edge the worker path had always
  had: a graph evicted under `vector.index_cache.max_bytes` leaves its snapshot
  behind, re-embedding one document usually replaces its chunks with the same
  number of chunks, and the next search would reload that snapshot and, seeing
  the vector count unchanged, adopt a graph from *before* the write as fresh at
  the generation *after* it. The cache now remembers the generation it wrote
  each snapshot at and refuses to call one fresh once the collection has been
  written to since, whichever path wrote it; a snapshot from a previous process
  keeps the count check, as before.

  What an operator should expect: `kimmy_vector_index_cache_bytes` falls to the
  graphs of collections that still exist, within a replication round on every
  member rather than on one; the `hnsw/` directory beside the database file
  loses the dropped collections' snapshots at the next start; and the first
  search on each surviving vector collection after the upgrade pays one
  rebuild.

- **A Decimal128 document is filed unkeyed on the member that accepts it, not
  only on its peers.** A document holding a `Decimal128` at an indexed path,
  written over HTTP, was stored on the accepting member and filed under a
  *real* index key there — `unkeyed` stayed 0, no warning, no
  `kimmy_index_unkeyed_total` — while both peers, applying the same bytes
  through replication, filed it unkeyed as [Indexes](docs/indexes.md) promise.
  The other two unkeyable shapes were filed correctly everywhere. The cause
  was the JSON edge: it emitted `$numberDecimal` but never read it, so the
  wrapper arrived as a nested document, which an index keys happily, while
  every re-decode of the stored bytes — the backfill, a replicated apply, the
  old image on a replace, update or delete — yielded a Decimal128. Three
  things followed on the acceptor: insert-then-`createIndex` and
  `createIndex`-then-insert disagreed on `unkeyed`; a later replace, update
  or delete unfiled the document from the unkeyed run it was never in and
  left its keyed entry behind; and a unique index accepted a Decimal128 at
  its path instead of the `400` it gives every other document it cannot key.
  The edge now reads `$numberDecimal` — the Extended JSON table in
  [HTTP API](docs/http-api.md) says so — and the value in memory is the value
  its bytes decode to, so the write path, the replicated path and the
  backfill file it one way. Storage is unchanged, and a Decimal128 already
  stored reads back as it always did. **An index entry filed before this fix
  is not repaired by later writes.** Unfiling recomputes the old image's keys
  from its stored bytes, which decode to a Decimal128 and classify unkeyed,
  so every later write to such a document removes an unkeyed entry that was
  never there and leaves the keyed one behind; the document is still found
  correctly, but the orphan is read by every scan of that range until the
  index is **dropped and recreated**. An operator whose members took
  Decimal128 writes through an indexed path on 0.24.0 or earlier should do
  that once per affected index ([ADR-139](docs/decisions.md)).

  Reading the wrapper opened a hazard the fix closes in the same change: the
  canonical order ranks a Decimal128 equal to every other number, so
  `{"v": {"$numberDecimal": "1.5"}}` in a filter — refused through 0.24.0
  only by accident, as `unsupported operator "$numberDecimal"` — would have
  matched every numeric `v`, and a `$pull` of one would have emptied an
  array of its numbers. A Decimal128 is now refused **on purpose** wherever
  a query or an update would compare one **on a caller's behalf** — that is,
  wherever the caller supplies the value being compared. A Decimal128 already
  *stored* is still ranked equal to every number by the canonical order, so
  `{"$pull": {"xs": 1}}` removes a stored Decimal128 element and `$group`'s
  `$min`/`$max` still rank one against the numbers beside it; that gap is
  older than this change and untouched by it. What is refused: as a filter
  operand under any
  comparing operator or inside a literal (`… cannot be compared in a
  filter`), as a literal anywhere in an expression, `$expr` included (`a
  Decimal128 literal is not supported in an expression`), as a partial
  index's bound, as the operand of `$min`, `$max`, `$addToSet`, `$pull` and
  `$pullAll` (`$pull cannot compare a Decimal128 operand`), and as a sort key
  a matching document holds (`cannot sort by "v": document 3 holds a
  Decimal128 there`) — each a `400` that names what to do instead. `$set`
  and `$push` store one intact, and `$type: "decimal"` finds such documents
  without comparing them ([Query language](docs/query-language.md),
  [Key encoding](docs/key-encoding.md)).

- **The aggregation ceiling's refusal no longer tells you to raise a setting
  that does not exist.** A pipeline over the 100,000-document limit was
  refused with "Narrow the pipeline with an earlier `$match`, or raise
  `server.aggregate.max_documents`". There has never been a
  `[server.aggregate]` section, and every section of the configuration file
  rejects fields it does not know — so an operator who followed that advice
  and wrote one into their file got a node that would not start. The message
  turned one refused query into a member that will not come back up. The
  ceiling is fixed by design, as [Aggregation](docs/aggregation.md)
  documents it, and both refusals — the one naming a stage and the one
  naming the source the pipeline reads — now say only the thing that works,
  which is to select less with an earlier `$match`. The example refusal on
  that page was quoted with an ellipsis that fell exactly where the false
  advice began; it now quotes the whole message. A test over the sources
  fails the build if any message names a setting the configuration parser
  would reject.

- **A vector index on a member that does not own the collection's embedding
  now notices the chunks that reach it by replication.** The search path
  decides whether a cached HNSW graph is still fresh by comparing the
  generation it was built at with the collection's vector generation, a
  counter that moves once per vector write; a graph whose generation matches
  is served as fresh, and one whose generation does not is served for at most
  30 seconds before it is rebuilt. Only a local vector write moved the
  counter. A chunk that arrives from a peer is applied by the sync path as a
  document write into the shadow collection, which never did, so on a member
  that does not embed for a collection — where every chunk arrives that way —
  the counter never moved at all. A graph built there matched it forever and
  was served as fresh until the process restarted, the graph was evicted, or
  the collection was dropped. Documents embedded after the build were absent
  from that member's results indefinitely, on exactly the members a
  deployment routes searches to, while the embedding member found them within
  30 seconds. Recall, never wrong data: a candidate is re-scored from the
  stored vector and a missing one is skipped. But the bound the design
  promises did not exist there.

  A replicated write into a shadow collection now moves the generation once
  it has committed — after, as a local write does, because a bump ahead of the
  commit would let a build read the new generation against the old data and
  serve that graph as fresh for a write it does not contain. A re-delivered
  entry, which peers send by design and which writes nothing, does not bump;
  a replicated delete of a chunk does, as a local one always has.

- **Dropping a database now takes a shadow collection that has no parent.**
  `DELETE /v1/db/{db}` dropped each collection and let every vector shadow go
  with its parent, in the parent's transaction. A shadow with no parent — the
  residue [ADR-138](docs/decisions.md) describes, where a parent's drop was
  applied before the shadow's create arrived — had no drop to go with, so it
  was skipped: the request answered `dropped: true` and removed the database
  row, but the shadow was still listed under the database, the next collection
  created there brought the database back with the shadow's chunks already in
  it, a vector-enabled collection recreated under the parent's name adopted
  them, and `kimmy_sync_divergent_collections` kept counting a database the
  operator had been told was gone. The drop now lists what the parent pass
  left behind and drops each such shadow directly, each as its own replicated
  entry, so every member holding the orphan removes it and its vector index
  in the same way it would any other dropped collection
  ([HTTP API](docs/http-api.md)).

- **A reconfigured vector collection no longer keeps serving its old graph
  on every member but the one that took the request.** `POST .../vector` on
  a collection that already had a configuration forgot the cached HNSW graph
  on the member that ran the route and on no other: on every other member the
  change arrived by replication, which runs no route, and the graph built for
  the previous configuration stayed resident with nothing to tell it apart —
  the shadow collection is kept, so the incarnation matched, and no vector is
  written, so the generation matched too. A metric change at the same width
  (the only in-place change a `byo` collection permits) left those members
  ordering every search by the old metric, because a graph scores with the
  metric it was built for, and the difference showed only in which hits came
  first. A width change on a server-embedded collection left them holding a
  graph that refused the query, so every search there was a `400` until the
  graph was evicted or the process restarted.

  Two things changed. The change-feed consumer that already forgets a dropped
  collection's graph now acts on a reconfiguration as well, on every member
  the entry reaches: it reads the configuration in force from the store,
  compares the cached graph's metric and width with it, and forgets the graph
  only on a difference. The comparison matters because the same entry reaches
  the consumer more than once — an anti-entropy window starts at the last
  witnessed stamp, inclusive, so a later round re-delivers it, and forgetting
  on every delivery would have discarded a graph already rebuilt for the new
  configuration each time; a re-delivered entry is now a no-op. And the cache
  itself now records the metric and width a graph was built for and declines
  an entry of another shape at the next search, exactly as it declines one
  from a previous incarnation of the same name — so a search is served by a
  graph of the configuration in force whether or not the consumer has caught
  up, and a "too small" verdict decided at one width is not reused at another.

- **A collection dropped and created again under the same name no longer
  keeps its predecessor's graph in memory or its snapshot on disk.** A
  collection id is derived from its name, so the recreated collection has
  the same id, the same cache key and the same snapshot path, and three
  places that decide what to keep asked only whether the id was in use. The
  change-feed consumer, reading a drop that arrived in the same round as the
  recreate, found a collection under the id and forgot nothing, leaving the
  old graph resident — declined on every search, but never released — and the
  old snapshot in place. The sweep at startup kept every directory whose id
  was live, so a recreated name's predecessor survived every restart, along
  with the `<id>.build` staging directory an interrupted build leaves. And a
  consumer that fell behind the feed reconciled only the graphs it held, so a
  snapshot whose graph had been evicted, or that a previous process wrote,
  was named by nothing. No wrong answers came of any of it — a graph and a
  snapshot both record the incarnation they were built for and are refused
  on a mismatch — but a recreated collection never searched on a member kept
  hundreds of megabytes of orphaned disk there indefinitely.

  All three now reconcile on the incarnation as well as the id, each half on
  its own stamp: a resident graph goes when it was built for another
  incarnation than the one standing under its id, and a snapshot goes when
  its own `meta.json` says the same; a `meta.json` that cannot be read is left
  for the first search to discard, as before. A directory is removed only
  when no build is writing it. The startup sweep removes every staging
  directory, since it runs before any build can begin; a lagging consumer
  now sweeps the disk as well as the cache, and leaves staging directories to
  the builds that may own them.

- **A collection dropped while its vector index was being built no longer
  gets that index installed afterwards.** Building a graph takes seconds at
  realistic sizes and runs on a read view of the store that is fixed when it
  starts, so a drop committing during the build changed nothing the build
  could see: it finished, saved its snapshot and installed the graph under an
  id no collection held any more. Forgetting the collection — from the drop
  route, the change-feed consumer or a reconciliation — removed the entry and
  the snapshot that existed at that moment and did not reach the build in
  progress, so a drop landing inside that window left a resident graph
  charged to `vector.index_cache.max_bytes` and a snapshot on disk until the
  graph was evicted or the node restarted; a drop landing just before the
  build's count installed a "too small" verdict instead, which costs no bytes
  and is never evicted at all. The window the entries above close was, for
  the length of one build, still open. Every forget now moves a
  per-collection marker that a build reads before it looks at the snapshot or
  the store, and a build that finds the marker moved when it comes to install
  discards its graph, removes the snapshot it wrote, and answers its own
  search with the exact scan — the answer a search on a dropped or replaced
  collection resolves to anyway. A forget that finds the name created again
  fences the same way, so a build started for the previous collection cannot
  install under the new one; a build of the live collection that happens to
  be under way when a late drop entry is read is discarded too and paid again
  at the next search — a rebuild, never a wrong answer.

- **Storing a document's vectors is one commit, and a failure part way
  through no longer leaves a torn chunk set.** Replacing a document's chunks
  — from the embedding worker or a client's `PUT .../vectors` — wrote each
  chunk as a commit of its own and then removed each stale tail chunk the
  same way, so a document of N chunks cost N commits and, under the
  `durable` class, N fsyncs, measured at about 4.6 ms apiece. A write that
  failed between two of them left the document holding some chunks from the
  new version in front of some from the old, a state nothing could tell
  from a finished one, while [Vectors](docs/vectors.md) described the
  replacement as all-or-nothing. Both writes now go through the scoped
  write ADR-149 introduces: every chunk and every tail delete of one
  document is a single transaction, committed once however many chunks the
  document holds, and a failure inside it leaves the previous chunk set
  exactly as it was. Deleting a document's vectors is one commit the same
  way. The vector generation that tells the index cache a graph is stale now
  moves only after that commit, never before it, and only when a chunk was
  written or removed — an empty chunk set stored over a document that had
  none used to move it for nothing. The change feed carries the same entries
  as before, published together after the one commit rather than one at a
  time.

- **The embedding worker commits once per provider batch, not once per
  document and once more for its position.** The worker stored the documents
  one provider call answers for — about thirty — one write each, every one a
  commit of its own and, under `durable`, an fsync of its own, and then
  recorded its oplog position in one more. A batch is now written through
  one scoped transaction with the position folded into the same commit: one
  commit and one fsync where there were about thirty-three, so `kimmy_commits`
  on a member that embeds falls to roughly one per provider call. A held
  position with nothing to embed is still one commit of its own, on the same
  one-second deadline as before, and `kimmy_embed_documents_total` and
  `kimmy_embed_chunks_total` count what they counted. A batch is also stored
  whole or not at all: a storage failure part way through now leaves every
  document of the batch unstored and the position where it was, rather than
  some documents written, the rest stale, and the position past them.

### Added

- **Resident memory is a `/metrics` series.** `kimmy_process_resident_bytes`
  is the process's resident set as the kernel reports it (`VmRSS` from
  `/proc/self/status`) — the figure a container memory limit is enforced
  against, which neither `kimmy_storage_bytes` (a file size) nor
  `kimmy_vector_index_cache_bytes` (an estimate of one part of the heap) is —
  and `kimmy_process_resident_peak_bytes` is its high-water mark (`VmHWM`),
  readable after the current figure has come back down. Both sit after
  `kimmy_vector_index_cache_bytes` in the engine's block, are read fresh on
  every scrape and every export, and reach the OTLP bridge as
  `kimmy.process.resident.bytes` and `kimmy.process.resident.peak.bytes`
  with unit `By`. Alert on the first against the container's limit;
  [Operations](docs/operations.md#capacity) says how, and what the gauge is
  for testing about memory that does not come back down
  ([ADR-147](docs/decisions.md)). 0 on a platform without `/proc`.

  Why: a 0.24.0 member with a 2 GiB limit climbed to exactly that limit
  under a read burst, held there for eleven minutes after the load on it
  ended, and was then gone with exit status 0 and no line in its log. Only a
  sampler shelling out to `docker stats` saw the climb; a deployment reading
  `/metrics` or a collector could not have.

- **Every exit is named in the log, and the one that cannot be is named by
  the next start.** A run that ends on an error now logs `exiting on an
  error` with the error's text, beside the two lines a signal has always
  logged. Both paths leave `kimmy.last-exit` in the data directory, saying
  how the run ended, its pid, build and time; the next start reads and
  removes it and logs `previous run ended cleanly`. A start that finds the
  database and no marker logs `previous run did not shut down cleanly` at
  `WARN` with the database file's age as `last_database_write_secs_ago` —
  the line an operator gets when a process was ended from outside by
  something that did not let it log, which is what happened to the member
  above. `kimmyd restore` writes a marker too, so a restored directory does
  not start with that warning ([ADR-147](docs/decisions.md)).

  **Expect that warning once per node on the first start after upgrading**:
  no earlier release wrote the marker, so a data directory from 0.24.0 or
  before has a database and no marker, and the node cannot tell an upgrade
  from a crash. The start after that is the first one the line means what
  it says.

- **`kimmy_sync_entries_skipped_total{reason}`** — replicated entries a round
  left rather than took. `unknown_collection` is a batch stopped at an entry
  for a collection this member has no record of — it neither holds the
  collection nor a tombstone for it: the window is re-served every round
  until a snapshot brings the collection, and the warning names it. A
  collection this member dropped is history and stops nothing.
  `beyond_advertised` is an entry above the vector the peer advertised before
  serving the window, taken by the next round. **Alert on
  `unknown_collection` sustained**: it is a member that cannot place what its
  peers are sending it.

- **`kimmy_sync_repair_rounds_total`** — rounds spent repairing against a
  peer: re-serving its oplog from a divergent collection's creation, or
  pulling its snapshot. Rising is a repair under way; it stops when the
  repair reaches the peer's tail. Both series are on the OTLP bridge
  ([ADR-148](docs/decisions.md)).

### Documentation

- **The sort language now says which element a key through an array reads.** A
  sort path that reaches several values — a field holding an array, or a path
  crossing one — is reduced to the *smallest* of them, and `-1` reverses the
  comparison rather than choosing the other end, so a descending sort orders
  by each document's smallest element too: descending, `[2, 3]` comes before
  `[1, 100]`, and the `100` never enters it. One comparison serves `find`,
  `find_and_modify` and the pipeline's `$sort`, so the three order a
  collection identically.
  [Query language](docs/query-language.md#sort-and-projection) states it,
  along with the empty-array case and the contrast against `$lookup`'s join
  key, which reads the first element of a path that crosses an array rather
  than the least; [Aggregation](docs/aggregation.md)'s `$sort` row now points
  there instead of restating the rule. Nothing changes about what the server
  does — this was true in every release and written down in none.

- **Three settings an operator can be told about by name are now in the
  settings table.** `server.advertise`, `storage.multi_chunk_docs` and
  `auth.oidc.allow_federated_admin` are each named in a startup refusal or a
  log line, and each was documented only in prose on another page.
  [Operations](docs/operations.md#settings) now carries them with their
  defaults beside every other key.

- **The write-path benchmark rows for storing vectors were re-measured after
  the one-commit change, and the operations guide now says `coalesced` slows
  a lone writer, the embedding worker included.** The two `put_vectors` rows
  in [Benchmarks](docs/benchmarks.md#the-write-path) were taken when each of
  a document's chunks was a commit of its own, so the four-chunk row cost
  3.3× the one-chunk row and the multiplier sat in the table without a name.
  Measured again on one machine, before and after, one chunk costs what it
  did, four chunks cost 3.2× less and thirty-two 14× less: the marginal chunk
  fell from a commit to about a fifth of a millisecond, and the page now says
  what ceiling the embedding worker runs against instead — one commit per
  provider batch, its position folded in. Beside `storage.durability`,
  [Operations](docs/operations.md#settings) now says that `coalesced` shares
  an fsync among *concurrent* committers only: a lone writer waits out a
  window for company that never comes, and the embedding worker is one, so
  on a member that embeds the class makes that member's own embedding slower
  per batch, not faster. [Vectors](docs/vectors.md#batching) says a batch's
  documents and the worker's position are one commit, where it used to say
  the storage write was still per document.

## 0.24.0 - 2026-09-06

### Changed

- **A document an index cannot key is stored, not refused — and it no longer
  wedges replication.** Three shapes used to draw a `400` from an index: a
  document holding arrays at two of a compound index's paths, one that would
  produce more than 1,000 index entries, and one with a `Decimal128` at an
  indexed path. Each is now stored and filed under the index's *unkeyed* run,
  which every scan of that index reads beside its ranges and rechecks like any
  other candidate — so every query still finds the document, and none finds
  it wrongly. A unique index still refuses such a document on a local write,
  because a unique index must be able to key every document it covers and the
  client is there to be told; replicated, it is filed unkeyed and warned about
  ([ADR-139](docs/decisions.md)).

  Why: a three-member cluster wedged twice in one hour. A member built a
  compound index while no document violated it; a peer that had not yet
  received the definition legally accepted a two-array document; when that
  document reached the holder, the holder could neither apply the entry nor
  skip it, every sync round failed as a `malformed frame`, and the member's
  whole inbound stream stopped for the life of the process with four
  collections diverging behind it. ADR-123 had covered the mirror order — a
  definition arriving after the document — by skipping the definition; this
  order had no answer. Refusing a document a peer has already accepted is a
  choice a leaderless store cannot make and converge, so the rule is gone
  rather than patched: an index is an access path, not a schema.

  What a client sees: the write returns `200`; `explain` reports
  `unkeyedCandidates` beside `indexEntriesRead`; the index listing, `describe`
  and `createIndex` report `unkeyed`, the number of documents the index could
  not key; `/metrics` gains `kimmy_index_unkeyed_total`, on the OTLP bridge as
  `kimmy.index.unkeyed`; and each such write is logged at warning naming the
  database, collection, index and document id. A replicated `createIndex`
  whose backfill meets such a document now **builds**, so
  `kimmy_sync_ddl_refused_total` no longer rises for it — that counter is
  left for a definition a member genuinely cannot apply.

  Breaking, deliberately: a client relying on the `400` to police document
  shape must check `unkeyed` on the index instead, or split the compound
  index into single-field ones, which key every shape.

- **The divergence check compares document counts against a member that
  has stopped, and says how old its reading is.** On a three-member cluster
  where one member's inbound replication failed every round for half an
  hour, four collections diverged in document count under the same names
  everywhere, and `kimmy_sync_divergent_collections` read 0 on every member
  throughout: the healthy members deferred the count half against the
  wedged one on every one of some 250 checks, because a member that is
  behind was read as a member catching up, and the wedged member's own
  gauge served a value nothing had re-examined with no series to say so.
  The count half now defers only while the peer is behind *and moving*, and
  compares once the peer's position has stood still for three consecutive
  checked contacts; each checked contact is counted in a new
  `kimmy_sync_divergence_count_probes_total{outcome="compared"|"deferred"}`
  (bridged as `kimmy.sync.divergence_count_probes.compared` and
  `.deferred`), so a count half that has never compared against anyone is a
  flat `compared`, not a clean 0. A new gauge,
  `kimmy_sync_divergence_check_age_seconds` (bridged as
  `kimmy.sync.divergence_check_age`), is seconds since the last contact
  whose round ran the check — **alert on it above a few multiples of
  `cluster.sync_interval_secs`**, and treat the gauge as unknown while it
  is. A failed round is now counted as `skipped` on
  `kimmy_sync_divergence_checks_total` as well as in
  `kimmy_sync_failures_total`, so `ran` + `skipped` is every round
  attempted; a PromQL rule that added the failures counter to the pair now
  counts a failed round twice and should drop the addition. The check still
  does not run on a failed round ([ADR-145](docs/decisions.md), amending
  ADR-133 and ADR-135).
- **The divergence check's "behind" is judged on what a member has
  processed, not on what it can serve.** The gate that decides whether a
  peer's document count can be trusted compared the peer's servable version
  vector against this node's witnessed one, and the two measure different
  things: a member that processed this node's latest entry from some origin
  without appending it — the loser of a concurrent write to one document, a
  schema change it refused, a unique-violation stamp it witnessed through a
  batch's coverage without ever being sent the entry — can
  serve less of that origin than it has processed, for ever, and read as
  behind for ever. Before ADR-145 its count was silently never compared;
  after, it was compared only once it had "stood still" for three checked
  contacts, so a converged idle cluster showed a trickle of
  `kimmy_sync_divergence_count_probes_total{outcome="deferred"}` from a
  member with nothing to catch up on. A sync round now asks a peer for both
  vectors on the frame it already spends (`AskVersions` gains a `witnessed`
  flag, answered by a new `Vectors` message) and gates on what the peer has
  processed; on a converged idle cluster `deferred` no longer rises. Rolls
  without failing a round: a member on the previous release ignores the
  flag and answers as before, and the requester gates that contact on the
  old rule and logs `peer answered without saying what it has processed`
  once per such member, so a `deferred` trickle during a roll is expected
  and ends with it ([ADR-146](docs/decisions.md), amending ADR-133 and
  ADR-145).
- **A drop is recorded and replicated wherever it lands.** `DELETE
  …/indexes/{name}` on a member that holds the collection but not the index
  used to answer `200 {"dropped": false}`, mint nothing, and do nothing
  cluster-wide — so a drop issued through a front that spreads requests
  across members was a silent no-op whenever it landed on a non-holder, and
  the index at the centre of the wedge above survived its own cleanup for 42
  minutes. It now mints the drop entry and records the tombstone under a
  fresh stamp, so the drop removes the index on every member that holds it,
  and on a clustered node is pushed to every live member before the
  response. `dropped` keeps its meaning — whether *this* member held the
  index — and `confirmation` says who applied it. A name a create would
  refuse is now `400` on drop too. A replicated drop declined as older than
  the index standing under its name is logged at info with both stamps and
  counted in a new `kimmy_sync_ddl_declined_total` (bridged as
  `kimmy.sync.ddl_declined`): a re-served window does that once and rarely,
  and a count that keeps rising is a member whose clock ran ahead when it
  created the index ([ADR-141](docs/decisions.md), amending ADR-123).

- **A failed request's log line names its event in an `event` field, and
  `message` is written once.** Every `request failed` line used to carry two
  `message` keys — the event name, which a `tracing` format string is, and
  the client-facing text — and the JSON format wrote both, so a parser kept
  one of the two without saying which. The line now carries `event:
  request failed`, `code` and `message`, each once, at all three levels; a
  pipeline that matched on `message == "request failed"` should match on
  `event` instead, and one that read `message` for the text now gets it every
  time. The pretty format renders `event="request failed"` where the bare text
  was. Nothing in the response moves ([ADR-144](docs/decisions.md), amending
  ADR-136).

### Fixed

- **Nine `/metrics` series were never on the OTLP bridge.** `kimmy_databases`,
  `kimmy_collections`, `kimmy_unique_violations`, `kimmy_commits`,
  `kimmy_fsyncs`, `kimmy_commits_grouped_total`, `kimmy_storage_bytes`,
  `kimmy_vector_index_cache_bytes` and `kimmy_up` were rendered by the
  `/metrics` route ahead of the process counters, which is the block the
  bridge reads and the block its guard test checks, so a collector-only
  deployment could not see unique violations, commit and fsync cost, storage
  size or the vector cache. They now render with everything else and reach
  the bridge as `kimmy.databases`, `kimmy.collections`,
  `kimmy.unique_violations`, `kimmy.commits`, `kimmy.fsyncs`,
  `kimmy.commits.grouped`, `kimmy.storage.bytes`,
  `kimmy.vector.index_cache.bytes` and `kimmy.up`; the guard now covers the
  whole page ([ADR-142](docs/decisions.md)). `/metrics` itself is byte for
  byte what it was.
- **`docs/openapi.yaml` no longer declares a `maximum` on a field the server
  clamps.** `FindRequest.limit`, the `limit` query parameter of
  `GET …/docs`, and `SearchRequest.k` carried `maximum: 10000`,
  `maximum: 10000` and `minimum: 1, maximum: 1000` while the server clamps
  each rather than refusing it, so a generated client that honoured the
  keyword rejected `limit: 50000` or `k: 2000` before sending — requests the
  server answers `200` with a shorter page — and `count`, which takes the
  `find` body, inherited a cap on a route that has none. The keywords are
  gone; each description states the clamp, `count` says which body fields it
  reads, and `docs/vectors.md` now documents that `k` defaults to 10 and is
  clamped to 1–1,000 (`0` is read as `1`, not as an empty page), which
  nothing had written down. The MCP tool schemas say the same: `find`'s
  `limit` and `vector_search`/`hybrid_search`'s `k` each describe their
  clamp, since both route through the code that applies it. A spec lint
  keeps a clamp out of the validation keywords from here on. Nothing the
  server does has changed.

### Added

- **`createIndex` and `dropIndex` confirm the change on every live member
  before answering.** On a clustered node each member SWIM considers alive is
  handed the window it lacks from this node, ending in the change — a push is
  a pull the sender starts, so a member's history never gains a hole
  ([ADR-143](docs/decisions.md)) — and the response carries `confirmation`:
  who applied or already held it, who refused it (counted on their own
  `kimmy_sync_ddl_refused_total`), and who did not answer within
  `cluster.ddl_confirm_timeout_secs` (default 10 s; `0` turns it off) or was
  too far behind for one push to reach. A
  client that creates an index on one member and writes through a front a
  moment later now finds the index enforced wherever the write lands, which
  closes the ~3.5 s window the wedge above came through. A node without a
  member set answers as before ([ADR-140](docs/decisions.md)).
## 0.23.2 - 2026-09-05

### Fixed

- **The cross-member divergence check no longer goes blind on a database that
  holds nothing but a vector shadow collection.** `kimmy_sync_divergent_collections`
  is built from a set that excludes vector shadow collections, because only the
  owning member builds one and comparing them would report that by-design
  difference on every round. The exclusion was wider than its reason: it also
  hid a shadow whose *base collection is gone*, which is not lifecycle lag but
  residue. A database left holding only such a shadow was therefore filtered out
  on both sides of the comparison, and a database present on one member and
  absent on another became structurally invisible — the gauge read `0` while
  `kimmy_sync_divergence_checks_total{ran}` climbed and `{skipped}` stayed at
  `0`, which is exactly the reading that is supposed to mean *checked and
  agreed*. An orphaned shadow is now compared; a shadow beside its collection
  still is not ([ADR-138](docs/decisions.md)).

  Measured on a live three-member cluster before the fix: a real one-sided
  difference held for over 60 seconds with every instrument reporting clean.
  Nothing about the wire, the gauge's name, or its meaning changes — what
  changes is what it can see.

### Documentation

- **The database drop contract now says to issue the drop once.**
  `DELETE /v1/db/{db}` drops the collections the receiving member holds at the
  moment it is applied, and that is what replicates. Sending it to every member
  at once is a race each peer can lose: a collection still in flight arrives
  after that peer's local drop and recreates the database there. A
  vector-enabled collection makes it easy to hit, since the owner's shadow
  replicates a moment behind. Drop on one member and confirm on the others.

## 0.23.1 - 2026-09-05

### Fixed

- **The runtime-stall gauge no longer latches on a deployment that reads its
  telemetry through a collector.** `kimmy_runtime_stall_seconds` is a
  high-water mark that clears when it is read, and 0.23.0 bridged it to OTLP
  through the shared, non-clearing read every other instrument uses. So the
  `/metrics` scrape cleared the mark and the collector's export did not: with
  both surfaces in use the two reported windows neither had measured, and with
  **only** a collector — the deployment the bridge exists for — nothing ever
  cleared it, so `kimmy.runtime.stall` climbed to the worst stall since process
  start and stayed there. A gauge that only ever rises cannot answer the
  question it exists for, which is whether a worker thread is blocked *now*.
  Each surface now keeps its own mark, fed by the same observation, so each
  reports the worst stall since **that surface** last reported one: the same
  meaning on both, over different intervals, and neither able to consume the
  other's. The two will not print the same number at the same moment, and
  [Operations](docs/operations.md) now says so — it is the one bridged series
  that is measured per surface rather than shared, because it is the only one
  whose read clears what it read. Nothing on `/metrics` changes: same name,
  same value, same reset-on-scrape behaviour it has always had.

## 0.23.0 - 2026-09-05

### Added

- **The divergence gauge now says whether it looked.**
  `kimmy_sync_divergence_checks_total{outcome}` counts contacts with a peer in
  which the cross-member divergence check `ran`, and contacts whose round
  completed without it because the pull was truncated by the batch cap
  (`skipped`). `kimmy_sync_divergent_collections` reading 0 meant two
  different things — *checked, and the peers agree* and *not checked at
  all* — with nothing scrapable to tell them apart, which left the documented
  alert ("gauge above 0") silent in exactly the state it most needs to speak:
  a sustained backlog silences the check, and a sustained backlog is when a
  divergence is most plausibly being created. Alert on the pair — the gauge
  above 0, **and** `ran` failing to increase on a node that has peers — and
  read `ran` flat with `skipped` rising as *unknown* rather than clean. A
  round that failed outright is counted in `kimmy_sync_failures_total` and in
  neither outcome, so `ran` + `skipped` + failures is every contact a node
  made. No peer name, node id or collection name appears in either series;
  the check itself, what it compares and when it runs are all unchanged.
  ADR-135.

- **A round whose pull the batch cap truncated still skips the check, and now
  there is a worked example of why.** A three-member cluster produced a
  245-second window that looked like a divergence the gauge had slept
  through, and was a backlog: five collections created on one member reached
  the other two at 219 s and 227 s and the gap closed by itself. On a
  truncated pull "the peer holds a collection I lack" and "I have not applied
  the entry that creates it here yet" are the same observation, and the
  two-contact confirmation — about 10 s at the default sync interval — is far
  too fast to filter a window of that length. Checking anyway would have held
  the gauge above zero for minutes on a healthy cluster, on every wave of a
  bulk load. The behaviour does not change; the operations guide now states
  the correlation plainly instead of leaving it to be inferred. ADR-135.

### Changed

- **Breaking, `kimmy-api` API: a failure's log level is a three-variant type,
  so one below `INFO` cannot be asked for.** `ErrorCode::log_level` and
  `ApiError::log_level` return `Option<LogLevel>` — `Error`, `Warn`, `Info` —
  `ApiError::at_level` takes one, and the public `ApiError::level_override`
  field holds one, all in place of `tracing::Level`. `at_level` is public and
  used to accept all five `tracing` levels while the log site handled three,
  with a fallback that fired `debug_assert!(false)` and then logged at `INFO`:
  `at_level(Level::DEBUG)` panicked a debug build and, in a release build,
  logged the failure one level louder than asked. Narrowing the type removes
  the state rather than the guard, and the match at the log site is now
  exhaustive over three arms with no fallback to get wrong. It also makes the
  rule the two entries below rest on structural rather than asserted — `None`
  is "not a log event" and there is no variant quieter than `INFO`, so neither
  can be written down incorrectly. **Nothing on the wire moves**: the status,
  the `error` code, the `retry` class, the message, the `request failed` event
  message and every code's published level are all unchanged, and the two
  overrides in the server pass `LogLevel::Error` where they passed
  `Level::ERROR`. ADR-137, amending ADR-136.

- **A node that cannot serve local embeddings now says so at `ERROR`.** It
  answers `501 not_implemented`, the same code as a caller asking for a
  reserved capability, so it used to be indistinguishable in the log from
  somebody else's request. It is not the same thing: it is a member
  provisioned unlike the rest of its cluster, every search of that collection
  landing on it fails, and behind a load balancer the other members hide it.
  It is raised above its code's level at the point it is constructed, so the
  lowering below does not bury it. ADR-136.

- **A failed request is logged at a level chosen by who has to fix it, not by
  its HTTP status.** Every 5xx used to write an `ERROR` line, which meant one
  client sending requests the reference documents as refusals could make a
  member look unhealthy: a test round produced seven `ERROR` lines, and all
  seven were refusals a passing test case had asked for on purpose. The level
  is now a property of the error code — `internal`, `misconfigured` and
  `snapshot` at `ERROR`; `timeout` and `provider_error` at `WARN`;
  `not_implemented` at `INFO` — and 4xx codes are still not logged at all, now
  because the code says so rather than because the status did. **Alert on
  `ERROR` is meant to be correct as written on an untuned node**; the levels
  and the list of codes that never log are published in
  [Operations](docs/operations.md#logs) and held to the server's own enum by a
  test, so they cannot drift apart. This changes what a node logs and nothing
  else — the status, the `error` code, the `retry` class and the message in
  the response body are all untouched, as is the `request failed` event
  message, which is the same on every level so one query still finds them all.
  ADR-136.

- **Breaking, `kimmy-client` API: `ErrorCode` knows `timeout`, and `Unknown`
  keeps the code it was handed.** The client's mirror of the server's code set
  had no `Timeout` variant and no `"timeout"` arm, so a `503 timeout` — a code
  the server has sent since ADR-099 — parsed as the unknown fallback, and a
  caller branching on the code could not see a timeout at all. Separately,
  `Unknown` was documented as keeping the string the server sent and did not:
  every unrecognized code became the literal `unknown`, so the one situation
  the variant exists for — a code newer than the client — was the one it made
  undiagnosable. `ErrorCode::Unknown` now carries an `Arc<str>` rather than a
  `&'static str`, which means `ErrorCode` is no longer `Copy` — though cloning
  one is an `Arc` bump and not a copy of the string. `Error::code()` still
  returns an owned `Option<ErrorCode>`; `Error::code_str()` is new and borrows
  the code's wire string rather than allocating one, as does the now-public
  `ErrorCode::as_str()`, which is what `Display` writes. Every comparison
  against a named variant is unchanged. The list of documented codes the client's
  round-trip test checks had also fallen two behind the server and now names
  all nineteen.

- **Documentation only: `docs/testing.md` states what is enforced instead of
  counting.** Its header claimed `1398 tests passing` over a per-crate column
  that summed to 874, against a workspace that measures 1947 — three numbers,
  no two agreeing, none checked by anything. Four measurements taken hours
  apart on one afternoon gave 1933, 1937, 1939 and 1947, each correct for the
  crate set it covered, which is the case against the count rather than against
  whoever last updated it. The header now names the four commands CI runs on
  every pull request instead of a result this file cannot assert, the table
  keeps what each crate is *for*, which does not go stale, and `kimmy-egress`
  and `kimmy-client` are in it for the first time.

### Fixed

- **Every `/metrics` series a collector can be given now reaches the OTLP
  bridge, and a test keeps it that way.** Twelve series were on `/metrics` and
  on no OTLP instrument, so a deployment that reads telemetry through a
  collector could not see them at all: the whole embedding worker
  (`kimmy_embed_documents_total`, `_chunks_`, `_deferred_`,
  `_skipped_not_owned_`, `_failures_`, `_provider_requests_`,
  `_provider_tokens_`, and `_provider_errors_total{kind}`),
  `kimmy_runtime_stall_seconds`, and — the pair an operator is told to alert
  on — `kimmy_sync_divergent_collections` with
  `kimmy_sync_divergence_checks_total{outcome}`. That last one matters more
  than its size: ADR-135 exists because the gauge reading `0` means *checked
  and agreed* or *not checked at all*, and the counter is what separates them,
  so a collector receiving the gauge without the counter is in exactly the
  state the operations guide says not to reason from. Eleven of the twelve are
  bridged here. Labelled series become one instrument per label value
  (`kimmy.sync.divergence_checks.ran` and `.skipped`), which is how every
  labelled series on this bridge was already carried. Nothing on `/metrics`
  changes — same names, same values, same scrape.

  `kimmy_request_duration_seconds` is the twelfth and is deliberately not
  bridged yet: every instrument here is observable, read by a callback when a
  collector asks, and OpenTelemetry has no observable histogram. Bridging it
  means recording at each request rather than adding a callback, which is its
  own change with its own bucket design. It is named, with that reason, in a
  `NOT_BRIDGED` list that the new test reads — so the exception is written
  down rather than silent, which is how the other twelve went missing.

- **Documentation only, no behaviour change:** the hardcoded counts of error
  codes are corrected, and most of them are gone rather than corrected. The
  server's `ErrorCode` enum has grown twice since the counts were written —
  `stale` with conditional writes, `timeout` with the request deadline — and
  three places still stated the old size with nothing checking them: the module
  documentation in `crates/kimmy-api/src/error.rs` said a new failure "cannot
  invent an eighteenth code", the M10 task table in
  [Roadmap](docs/roadmap.md) said "the seventeen codes are closed by the
  compiler", and ADR-057 said `wait` was two codes and `no` was twelve, where
  they are now three and thirteen. **The number is removed wherever the
  sentence did not need one** — "the code set is closed by the compiler" is the
  same claim without a figure that can rot — and ADR-057, being a settled
  record, is amended in place rather than rewritten: the amendment marks the
  bullets as an M10 snapshot, names the two codes that joined since, and points
  at `ErrorCode::retry()` and the contract test that already holds every code's
  retry class to the enum, instead of writing a fresh count for someone to find
  wrong later. `crates/kimmy-api/src/error.rs` also now records beside the enum
  that adding a variant means editing `kimmy-client` too, which shares no code
  with the server by design and which no test points an author at. The
  mutation-pass finding in [Testing](docs/testing.md) keeps its "thirteen of
  the seventeen" — it is the dated record of a run against a set that really
  did hold seventeen codes, and updating the figure would falsify it.

- **Documentation only, no behaviour change:** ADR-123 now carries a forward
  marker to ADR-132. ADR-132 withdrew one of ADR-123's promises — that two
  members creating one index name with different definitions each keep their
  own and the refusal is counted in `kimmy_sync_ddl_refused_total` — for the
  case where both definitions carry a creation stamp, and said so in its own
  record; ADR-123 said nothing, so a reader landing there read a promise that
  is no longer true for that case with nothing pointing forward. The marker
  sits at the head of ADR-123 and beside the paragraph it amends, and states
  the scope in both places: the counter does not rise where **both**
  definitions carry a stamp, that case settles on the later stamp, and
  ADR-123 holds exactly as written where either carries none. The 0.22.0
  entry below, which stated the new rule without that scope, is corrected in
  place for the same reason: on an upgraded cluster every index that already
  exists is unstamped, so a reader of that entry alone had the wrong model for
  the whole population they were about to roll.

- **The aggregation reference now says what `$count` and `$group` do over an
  empty input stream.** Nothing changed in either stage; what was missing was
  any way to derive their answers from the documentation, and they differ.
  `$count` computes one number over the whole stream and that number is
  defined when the stream holds nothing, so it emits **one document holding
  `0`** however the stream came to be empty — a `$match` that selected
  nothing, an `$unwind` that dropped every row, a `$skip` past the end, an
  explicit `$limit: 0`, all answer `[{"n": 0}]`. `$group` over that same
  stream emits **nothing at all**, `{"_id": null}` included, because it
  produces one row per distinct key and an empty stream has no keys. The two
  are the same rule asked different questions, but the difference decides the
  read: a total taken from `$count` is always present, where a pipeline
  ending in `$group` can legitimately answer `[]` and `{"_id": null}` is not
  a promise of one row. `docs/aggregation.md` states both, in the stage table
  and beside the accumulators' own "nothing to work on" case, which is a
  different one — a group that exists and had nothing usable in it, not the
  absence of any group. Both behaviours are now held by tests.

- **`$count` is documented as blocking, which it always was.** The
  aggregation reference defined blocking as a stage that cannot emit until it
  has consumed everything, then listed only `$group` and `$sort` — `$count`
  meets the same definition and was named nowhere. The term was also used in
  the stage table and defined 550 lines below it with no link between the
  two; the `$sort`, `$group` and `$count` rows now link to the definition.
  Nothing about the memory ceiling changes: a pipeline's input is materialised
  before the first stage and every stage works on that whole set.

- **The error table in `docs/http-api.md` is now held to the server's code
  set.** A contract test already pinned `docs/openapi.yaml`'s `ErrorCode`
  schema to the enum, but nothing checked the prose table — the one a client
  author actually reads — so a new code could go missing from it silently. The
  new test asserts the table's codes are exactly the served set and that its
  `retry` column matches what the server sends for each one. The table was in
  fact complete and correct; what was missing was anything that would notice
  when it stopped being.

## 0.22.0 - 2026-09-04

### Added

- **A cross-member check makes a silent divergence alertable.** Every
  anti-entropy round whose pull reaches the peer's true tail — nothing left
  to pull, or this round's own batch was not truncated by the cap — now also
  asks that peer what it holds: every collection id, and one collection's
  live document count, chosen in turn so no round pays for more than one
  collection's scan. `kimmy_sync_divergent_collections`, a gauge, moves once
  a collection is found disagreeing twice running: two consecutive contacts
  with the same peer for a collection-existence finding, two consecutive
  probes of that specific collection against that peer for a document-count
  finding, since only one collection is probed per contact and those are not
  the same two contacts once more than one collection is in rotation — each
  half clears independently the moment its own next relevant check no longer
  sees it. It moves for the exact condition below: a member missing a
  collection or a run of documents a peer holds, with
  `kimmy_replication_lag_seconds` at 0 and `kimmy_sync_failures_total`,
  `kimmy_sync_peers_backing_off` and `kimmy_sync_ddl_refused_total` all
  unmoved, because nothing about it fails a round. Runs on the existing
  `cluster.sync_interval_secs` cadence, so it still runs during a modestly
  busy cluster and not only an idle one; a backlog that never drains under
  the batch cap on any round leaves the check unrun and the gauge holding
  its last value, which is *not checked*, not *not divergent*. A peer that
  has simply not pulled this node's own recent writes is not flagged on
  that lag alone. A peer that answers an empty batch while claiming its
  tail was not reached — which a correct peer cannot produce — fails the
  round rather than being read as a clean or skipped check. It reports; it
  does not repair — see the operations guide for what it cannot catch. No
  collection or database name appears in the metric. A second wire change
  this release, alongside `Entries`': old and new peers cannot exchange
  this check, and the cutover has its own rollout shape in the operations
  guide. ADR-133.

- **`$unwind`'s `includeArrayIndex` is implemented rather than dropped.** The
  named field carries the position of the array element that produced each
  row, and `null` on a row no fan-out produced. A name beginning with `$`, or
  equal to `path`, is refused: this language reads `"$name"` as the field
  `name`, so a field named that way could never be read back, and the second
  would overwrite the element just placed there. ADR-129.

### Changed

- **Breaking, stored format and cluster wire: an index carries the stamp of its
  creation.** `IndexMeta` gained `created`, recorded in the collection metadata
  and carried in the `CreateIndex` entry, and it is what the two fixes above
  compare against. There is no shim and no migration — pre-1.0 the format is
  changed outright. **An index that already exists on disk carries no stamp,
  and reads as older than every drop and every rival**: a replayed drop removes
  it and a rival definition is refused and counted, which is exactly the
  behaviour of 0.21.0. It also heals on its own where it can: a member holding
  the same definition *with* a stamp hands it over on the next round. Where no
  member has one — an index every member created before this release — drop and
  recreate it **on one member** and let that replicate, rather than recreating
  it on each, if you want its name settled rather than counted. Nothing is
  added to `/metrics`, to the index listing on `/v1`, or to
  `docs/openapi.yaml`. ADR-132.

- **Two members that create the same index definition independently now agree
  on when it was created**, not merely on what it is. The creation stamp is
  what decides whether a replayed drop applies, so one definition under two
  stamps answered one drop two ways — one member keeping the index, the other
  losing it, permanently, with `kimmy_sync_ddl_refused_total` still at 0 and
  the lag gauge at 0. The later of the two stamps now stands on both, and it
  only ever moves forward. ADR-132.

- **Breaking, cluster wire: a batch answer now carries where the window
  ended.** `Message::Entries` gained `scanned_to` (the last stamp the sender's
  scan examined, an entry it withheld included) and `exhausted` (whether it
  stopped there because the oplog ran out), and changed from a newtype variant
  to a struct variant to do it. There is no compatibility shim and no version
  negotiation — pre-1.0 the cluster wire is changed outright — so a node of
  this version and a 0.21.0 node **cannot replicate with each other in either
  direction**: the round fails as a malformed frame and `kimmy_sync_failures_total`
  rises on both. Roll every member. Nothing on disk changes, and no client-facing
  route, response or `/v1` promise is affected. ADR-127.

- **Breaking: an explicit `null` where a field is optional is refused rather
  than read as absent.** A key present with a `null` value reached the server
  as though it had never been sent, so `{"if_stamp": null}` on `update`,
  `delete` or `find_and_modify` performed the write **unconditionally** — the
  conditional-write guard of ADR-084 silently removed by the value it was
  given — and `{"filter": null, "multi": true}` on `delete` matched every
  document and **emptied the collection**, the one request whose typo is
  indistinguishable from its intent. Such a body now answers `422` naming the
  field, in the same envelope and the same wording a wrongly-typed value
  already produced: `if_stamp: invalid type: null, expected a non-null value`.
  **Omitting the key is unchanged** and still means absent; only an explicit
  `null` is refused. It applies to every optional field of every closed
  request shape — `find`, `update`, `delete`, `find_and_modify`, index
  creation, webhook registration, both searches and `POST .../vector` — and to
  the matching MCP tool arguments, since `delete`'s `filter` reaches the same
  code either way. The tools' advertised `inputSchema` no longer offers `null`
  as a valid value or as the default, which is what a model reads before it
  calls one. Nothing stored or replicated is affected: the refusal sits on a
  request-only mirror of the vector configuration, so records that have always
  serialized an unset field as a literal `null` still load and still
  replicate. **Breaking for a client that sends `null` for a field it means to
  omit**, and a `0.MINOR` bump for it. ADR-128.

- **A `byo` provider configuration carrying a field that does not exist is now
  refused instead of accepted.** `{"kind":"byo","nosuch":1}` on
  `POST .../vector` answered `200` and configured the collection, having read
  `nosuch` and dropped it; it now answers `422` naming the field, the way
  `open_ai`, `ollama`, `custom_http`, `cohere`, `gemini`, `local` and `profile`
  always have. `byo` is the default provider, so this was the kind most likely
  to be configured and the only one that was open — its variant carried no
  fields at all, and the attribute that refuses unknown fields does not reach a
  variant with no body. The same key under a `[vector.providers.<name>]`
  profile now stops the node at startup rather than being ignored, and
  `kimmyd check-config` reports it without starting anything. A `byo`
  configuration with no stray key is unaffected in either place. **Breaking for
  a client that sends a field beside `"kind":"byo"` the provider does not
  define, and for an operator whose configuration file carries one — that node
  refuses to start on a file it started on before** — and a `0.MINOR` bump for
  it. **The encoded form is unchanged** — `{"kind":"byo"}` in JSON, a one-key
  document in the BSON that goes on the replication wire and to disk,
  `kind = "byo"` in TOML, all identical before and after — so nothing stored
  needs rewriting, there is no shim, and members may be rolled in any order.
  The keys that used to be accepted were never stored, so no existing record
  carries one. ADR-134.

### Fixed

- **A member no longer silently and permanently loses committed documents to a
  peer.** A node catching up by more than one batch could discard the remainder
  of a sync window and mark it seen, so no later round ever re-served it. Two
  causes, both closed. First, the 1,024-entry batch cap was spent *before* the
  `UniqueViolation` entries a peer never ships were filtered out, so a window
  truncated at the cap could return 1,019 entries with the peer's tail nowhere
  near reached; the cap is now spent on the entries that actually ship, so a
  batch shorter than the limit means what the receiver believes it means.
  Second, the receiver read any short batch as "the peer's whole tail" and
  absorbed the peer's entire version vector — witnessing every entry behind the
  window without applying one of them; it now takes the peer's own report of
  where the window ended instead of deducing it from a count, so no future
  filter can reopen the same hole.

  **How it looked.** Nothing failed, so nothing said so:
  `kimmy_replication_lag_seconds` 0 on every member, `kimmy_sync_failures_total`
  0, `kimmy_sync_peers_backing_off` 0, `/v1/topology` all live, and not one log
  line on the members that lost the data. Observed on a three-member cluster
  running 0.21.0: two collections held documents on the member that created
  them and answered `404` on both peers forty-five minutes later, and a full
  `_id` comparison found a 2,018-document collection holding 1,518 on one
  member and 1,501 on another — a contiguous run of 500 ids missing from both,
  plus a further 17 missing from the second. One bulk insert, discarded from
  the window remainder by both pullers. The preconditions are ordinary: a
  member more than one batch behind, and one cross-member unique collision
  anywhere inside the window.

  **If you have been running a cluster under load with unique indexes, assume
  members may already disagree.** This release stops the divergence; it does not
  repair one that has already happened. Compare collection lists and document
  counts across members directly — lag 0 and quiet counters are precisely this
  defect's signature, not evidence of convergence. Expect the losses to
  **overlap** rather than be disjoint: one lost window on an origin is missing
  from every member that was behind it, so a member-by-member count is not the
  sum of what went missing, and repairing from a member that has one run does
  not tell you the others are whole. Compare `_id` sets, not counts alone.
  ADR-126, ADR-127.

- **`$unwind` over a path that crosses an array emitted duplicate,
  unchanged rows instead of unwinding anything — and, depending on what the
  crossed element happened to hold, could instead emit one unchanged row
  that looked correctly unwound but was not.** `$unwind: "$x.b"`, where `x`
  itself holds an array (at any length, including one), read a value at the
  path to decide what to do and then failed silently to write each element
  back through the array — there is no single place to put it, whatever is
  found there. Both symptoms are now the same `400`, naming `$unwind` and
  the path, decided by whether the path crosses an array **by a named
  field**, never by what is sitting at the far end of it: `items.sku` over
  an array of `{sku, qty}` now refuses too, where it previously passed the
  document through unchanged. A **numeric** segment after the array is
  still not refused and is unaffected — `$unwind: "$a.0.b"` addresses a
  position, not a name, and reads it the way every field-path option here
  reads a numeric segment: as an index and as a field literally named that
  number, not only the latter the way a computed expression would. **Whether
  a pipeline is even legal now depends on the documents it meets, not on the
  pipeline text** — the same pipeline can run correctly for months and then
  refuse the day an ordinary write adds one document shaped this way, and
  one such document fails the whole request. A path that never crosses an
  array by a named field is unaffected. The refusal names the concrete fix,
  not just the problem: `$unwind: "$items.sku"` is told to unwind `$items`
  first and read `sku` on each resulting row, rather than being handed
  internal path-traversal vocabulary. ADR-130.

- **A misspelled key inside a pipeline stage was ignored, so the stage ran
  with the option silently off.** `{"$unwind": {"path": "$a",
  "preserveNullAndEmptyArrays": true}}` written one character short kept every
  document with an empty array out of the result and answered `200`, and the
  same held for `$lookup`'s and `$replaceRoot`'s operands. A stage whose keys
  are **vocabulary** — `$unwind`'s document form, `$lookup` in both forms,
  `$replaceRoot` — now refuses a key it does not define, `400`, naming the key
  and listing the ones the stage takes; the same closure covers
  `$dateToString`'s `format` and `$switch`'s `branches`, where a typo had
  quietly returned the default format in every row. A closed key's **value**
  is checked too: `"preserveNullAndEmptyArrays": "true"` or `: 1` reverted the
  option to `false` and is now refused by name. **`$match`, `$project`,
  `$sort` and a `$group`'s output names are deliberately left open and always
  will be** — their keys are field names the caller chose, not words this
  database defines, so there is nothing to check a key against. **Breaking for
  a pipeline that carried an unknown key in one of those stages**, which until
  now ran with that key discarded. ADR-129.

- **`explain: true` on `update` and `delete` performed the write it was asked
  to describe.** Inspecting a `multi: true` delete before running it deleted
  every matching document — the request an operator makes precisely to avoid
  that. Both routes now run the same read-only scan `find` and `count` use:
  nothing is written, no write transaction opens, and the engine's commit
  counter does not move. The write-outcome fields keep their names and their
  meaning — `matched`, `modified`, `deleted` and `commits` report `0` and
  `stamp` is absent, identical to a write that matched nothing — while what
  the write *would* touch is reported as `explain.documentsMatched`, the field
  `find`'s own `explain` has always carried. **`explain` combined with
  `if_stamp` is now refused `400`**: a plan checks no version, so it cannot
  honestly answer whether a conditional write would land, and the document it
  reports as matched may be the one the real write refuses `409 stale`.
  ADR-131.

- **`find` with `limit: 0` returned one document instead of an empty page**,
  on the unsorted path and on a `sort: {"_id": 1}` request, whenever the
  first document the scan examined happened to match the filter — an empty
  filter over a non-empty collection always qualifies. `limit: 0` is a
  documented, legal request for an empty page (`FindRequest.limit` has
  `minimum: 0`), and the sorted paths already honoured it; the unsorted scan
  handed a match to the page before checking whether the page's bound had
  already been reached. The bound is now checked first.

- **A replayed index drop no longer deletes a newer index of the same name.**
  An index that is created, dropped and created again derives the same id each
  time, and anti-entropy re-serves overlapping windows as a matter of course —
  so the drop between the two creations arrived again after the recreation and,
  with nothing to compare it against, removed an index nobody had dropped. It
  now leaves its tombstone and leaves the index alone. Observed on a
  three-member cluster running 0.21.0: a collection listed **no indexes on any
  member**, though three stood on all three an hour earlier. This also closes
  the half that could not repair itself — where the newer creation is the
  member's own, no peer can re-serve it, so the index stayed dropped there for
  good. ADR-132.

- **Two members that create one index name with different definitions now
  converge instead of staying divergent.** ADR-123 left both standing, each
  member keeping its own and counting the refusal; the 0.21.0 round watched two
  collections sit that way, with `kimmy_sync_ddl_refused_total` at 9 / 15 / 9
  and no path back to one schema. **Where both definitions carry a creation
  stamp**, the later of the two now wins on every member, which is how two
  concurrent writes to one document already settle. The member whose
  definition loses logs a warning naming the index and what differed, and
  rebuilds the name under the winner. Where either definition carries none —
  and on an upgraded cluster **every index that already exists carries
  none** — the 0.21.0 behaviour stands unchanged; the creation-stamp entry
  under *Changed* above says what that means and how to settle such a name.

  `kimmy_sync_ddl_refused_total` therefore **no longer rises for that case** —
  the stamped one. It is unchanged for the case that still needs an operator —
  a definition a member's own documents cannot be built under — and, where the
  winning definition cannot be built on the receiving member, that member keeps
  the index it already had rather than ending with neither. Creating a
  conflicting index through the API is unaffected: a client is still refused
  `409`, naming what differs. ADR-132.

## 0.21.0 - 2026-09-03

A minor when it ships, not a patch. Nothing changes on the wire between
members and nothing on disk that a 0.20.0 node cannot read: the one new
table is additive, and a node of this version and a 0.20.0 node replicate to
each other. But one thing a 0.20.0 node accepted is refused now — a query
string on a route that reads none — and the pre-1.0 policy puts that behind
a `0.MINOR` bump. The other entries fix what a test round against a
three-member cluster running 0.20.0 found: a replayed index definition that
stopped replication for ever, and a per-document commit on every member
that the one-transaction sync batch of 0.20.0 had moved rather than removed.

### Added

- **Three new series make a wedged peer visible.** `kimmy_sync_failures_total`
  counts anti-entropy rounds that failed, any cause; `kimmy_sync_peers_backing_off`
  is how many peers this node is currently leaving alone after failures;
  `kimmy_sync_ddl_refused_total` counts replicated schema changes this node
  skipped. All three are pushed by the replication loop after every tick,
  reached peers or not, through a new `on_round` hook beside `on_lag`, and
  bridged to OpenTelemetry. `kimmy_sync_failures_total` rising while
  `kimmy_replication_lag_seconds` sits at 0 is exactly the shape of the wedge
  under *Fixed* below; the operations table says to alert on it, and its lag
  row now says that a failing round leaves the gauge where the last good
  round put it. `on_lag` is unchanged: an unreachable cluster still has
  unknown lag, not zero (ADR-122), which is why the counter and not the gauge
  carries this signal. ADR-123.

### Changed

- **A replica builds a replicated unique index over data that already
  violates it, and records the collision, rather than refusing the
  definition.** A unique index created on one member and replayed on another
  whose documents already share a key used to be refused by the backfill —
  and, because that refusal failed the sync round, refused for ever. The
  replica now builds the index in full, every entry added, so index-backed
  queries stay complete and every later local write through it is checked,
  and records one violation per shared key naming every holder, the way a
  merged write's collision is recorded: counted in `kimmy_unique_violations`,
  logged at warning, minted as a `UniqueViolation` entry for change streams
  and reported by the violations route. This is ADR-020's rule applied to a
  definition rather than a document; a *local* create over violating data is
  still refused, because the client is there to be told. ADR-123.

- **A query string on a route that takes no query parameters is refused.**
  Only the routes that declare a parameter — `GET .../docs`, `PUT` and
  `DELETE .../docs/{id}`, `GET .../describe`, `GET .../violations`,
  `DELETE .../vector`, `GET .../watch` — ever read their query string, so
  the closure of 0.20.0 reached them and nothing else: `POST
  .../update?if_stamp=<stale stamp>` answered `200` and rewrote the
  document, because `if_stamp` is a body field there and the parameter was
  never read, while the same misspelling on `GET .../docs` was the
  documented `400`. `?bogus=1` on `find`, `count` and `bulk`, and
  `?multi=true` on `update`, answered `200` having ignored it. Every REST
  route now refuses any query string it does not read, `400 bad_request` in
  the envelope naming the first parameter and saying the route takes none;
  the routes that read one still refuse an unknown parameter by name as
  before. A bare `?` with nothing after it is not refused. `/mcp` is a
  separate transport and is unaffected. **Breaking for a client that sends
  a query parameter to a route that takes none** — including a health probe
  with a cache-busting parameter — and a `0.MINOR` bump for it. The Rust,
  Python and Go clients, the CLI, the conformance scenarios, the examples
  and every documented request were audited and send none. Found by a test
  round against a three-member cluster running 0.20.0. ADR-124.

- **`describe?sample=0` is refused.** `GET .../describe` answered `sample=0`
  with `200 {"sampled": 1}`, clamping a value the specification declares
  `minimum: 1` where every other query parameter a route cannot honour is a
  `400`. It is now `400 bad_request` naming the parameter and the minimum. A
  value above 1,000 is still clamped to 1,000, which the reference and the
  specification now both say. Found by a test round against a three-member
  cluster running 0.20.0.

- **A projection operator is refused by name.** `{"items": {"$slice": 3}}`
  or `$elemMatch` in a projection was refused with `projection value for
  "items" must be 0 or 1`, which told a reader porting a query nothing about
  why. The message now names it — `projection operator $slice is not
  supported for "items"; a projection value must be 0 or 1` — and the
  reference states the rule the value is read by. Status and code are
  unchanged. Found by the same test round.

### Fixed

- **A replayed index definition the replica could not build wedged
  replication with that peer permanently, with the lag gauge at 0 and every
  member live.** Observed on a three-member cluster running 0.20.0. A
  compound index over two array fields was created on a collection with no
  document holding both — accepted — and dropped 28 seconds later; both
  replicated. A document with arrays at both paths was then inserted, which
  is legal once the index is gone. Every later anti-entropy round that
  re-served the window holding the `CreateIndex` entry (windows overlap by
  design) rebuilt the index, and the rebuild's backfill met that document and
  failed. The error was not the one the round knew how to skip, so the round
  failed, its witnessed vector was discarded, coverage never advanced, and
  the same window was re-requested for ever with backoff to 300 s; the
  `DropIndex` behind it in the window was never reached. A second instance
  minutes later replayed a unique index whose backfill collided on the
  puller's copy. Writes on one member never reached the others again. Two
  fixes. Dropping an index now leaves a tombstone (`indexes_dropped`, under
  the drop's originating stamp, kept for `tombstone_retention_secs`, carried
  by backups, recorded even on a member that never held the index), and a
  creation older than the tombstone is history and is not applied — the rule
  collections have had since ADR-034. And a replicated schema change this
  node's own data refuses — an index its documents cannot be built under, an
  index name already taken here by a different definition, an enforcement
  mode this build does not implement — is skipped, logged once at warning
  with the database, collection, index and reason, counted in
  `SyncOutcome::ddl_refused`, and witnessed so it is not re-served; the
  entries behind it arrive. The snapshot route — served to exactly the peer
  most likely to hold such documents — classifies a definition the same way,
  so a refused index on a snapshot page is skipped and counted while the
  documents restore. Any other error still fails the round. Defended
  by `a_replayed_index_that_cannot_be_built_does_not_stop_the_entries_behind_it`,
  `a_dropped_index_never_comes_back_through_a_replayed_create`,
  `a_peer_that_receives_the_drop_before_the_create_never_builds_the_index`
  and their counterparts over real sockets. ADR-123.

- **The embedding worker checkpoints its oplog position by deadline, not
  once per entry.** The worker runs on every member and consumes the member's
  own arrival index, so it sees every write — its own and every replicated
  one — and it recorded its position after each entry it had nothing to do
  with, in a write transaction of its own, which under the default `durable`
  class is an fsync of its own. Measured on a three-member cluster running
  0.20.0: a 1,000-document bulk insert into a collection with no vector
  configuration converged on every member in 3–5 s, and then all three
  members, the writer included, kept committing at a steady ~18/s for about
  75 s until each had added roughly 1.2–1.3 commits per document — about
  1,320 commits per member for 1,000 documents; small bulks cost a replica
  exactly n + 1. The one-transaction sync batch of 0.20.0 had moved the
  per-document commit one step downstream rather than removing it, and the
  replication lag gauge read hundreds of seconds on the replicas while the
  trickle ran. The position is now held with the batches and written by the
  same flush — with a batch, at stream end, before a reconfiguration's
  backfill, or after at most one second when there is nothing to embed — so
  a replicated batch published in one burst, or a local bulk with no
  vectors, costs one position write however many entries it holds, a lone
  entry's position lands within about a second, and a steady trickle costs
  at most one checkpoint a second. The single-node form of the same cost was
  the measured two-commits-per-insert write gap in
  [Benchmarks](docs/benchmarks.md); it is closed by the same change. What an
  operator sees: `kimmy_commits` and `kimmy_fsyncs` no longer rise one for
  one with documents on any member, and a restart re-processes up to a
  second of the stream, which is safe because embedding is idempotent and
  every other outcome is re-derived from what is stored. ADR-125.

- **`DELETE .../docs/{id}` reports the tombstone's stamp.** Every write
  reports the version it produced, and `POST .../delete` of one document
  did, but the by-id delete answered `{"deleted": 1}` alone — the one write
  a client could not follow with the version it had just made. It now
  carries `stamp` exactly when `deleted` is 1; a missing document is still
  `{"deleted": 0}`. Additive, so a client that ignores the field sees no
  change. Found by a test round against a three-member cluster running
  0.20.0.

## 0.20.0 - 2026-09-02

A minor when it ships, not a patch. Nothing changes on the wire between
members, a 0.19.1 node reads everything this one writes, and the two replicate
to each other. But three things a 0.19.1 node accepted are refused or answered
differently now, and the pre-1.0 policy puts them behind a `0.MINOR` bump: a
request body or query string carrying a field the route does not define is
refused; a `$$variable` string in a `$lookup` sub-pipeline `$match` is refused
instead of matching nothing; and JSON object key order now survives the
boundary, so update operators apply in the order written and a document keeps
the field order it was stored with. The replication lag gauge also changes
what it measures, which matters to anyone alerting on it. All five entries
below come from one test round against a three-member cluster running 0.19.1.

### Changed

- **A request body with a field the route does not define is refused.**
  `find`, `count`, `aggregate`, `update`, `delete`, `find_and_modify`, index
  creation, collection creation, login, the user, role and webhook routes,
  vector upload and both searches all accepted `{"limitt": 5}`, or
  `{"explain": true}` on `aggregate`, and answered `200` having ignored it;
  only the vector configuration route refused. Every request shape is closed
  now: a field the reference does not list, at the top level or inside a
  nested shape such as an index's `fields` entry or a search's `weights`, is
  `422 bad_request`, and the message names the field and lists the ones the
  route takes. A grant inside a user or role body is closed too, and that is
  the case that mattered most: `collection` defaults to `*`, so a misspelt
  `colection` was not dropped but widened the grant to every collection in
  the database. Query strings are held to the same rule at `400`: `?limt=5`
  on `GET .../docs` is refused by name, and `?limit=abc` — which was bare
  text with no `error` code — is now in the envelope. Document bodies —
  insert, replace, bulk — are content and take any field, as before.
  **Breaking for a client that sends a field or query parameter the route
  does not define.** The Rust, Python and Go clients, the CLI, the
  conformance scenarios and every documented example were audited and send
  none. The MCP tools refuse an unknown argument the same way, as the tool's
  error result naming it, and their schemas declare
  `additionalProperties: false`. No switch to accept and ignore is offered: a
  field the server does not read is a request it cannot honour, and answering
  as if it had is the bug this removes. ADR-121.

- **`kimmy_replication_lag_seconds` now measures how far behind in time a
  node is, not the width of the history it lacks.** It used to be the span of
  origin timestamps between the newest entry this node had applied and the
  newest a peer held, worst origin. A bulk insert mints all its stamps within
  a fraction of a second, so a replica minutes into draining one read 0 the
  whole way through; on a three-member cluster the gauge stayed at 0 across a
  78-second, 1,000-document backlog and a 492-second, 4,000-document one, and
  only climbed once writes were spread over many minutes. It is now the
  seconds since the newest entry this node has applied from any origin a peer
  holds newer entries of, worst peer in the last round: about 30 seconds
  into a backlog, climbing until it drains, 0 when caught up. What an
  operator watching it will see differently: a backlog now shows up and grows
  while it lasts, so an alert threshold is reached by any backlog that
  outlives it rather than only by long-spread writes; the caught-up reading,
  the hold-last-value-through-an-outage behaviour and the stale-rejoiner
  verdict are unchanged. One reading is worth knowing: an origin quiet for
  hours that then writes once shows the length of that silence for a single
  round on each peer, until the entry is pulled — the old measure spiked the
  same way. The `# HELP` text on `/metrics` and the OpenTelemetry description
  say the new thing. ADR-122.

### Fixed

- **A replica applies a sync batch in one transaction, not one per
  document.** A client bulk insert was one commit on the node that accepted
  it and about one commit *per document* on every node that replicated it,
  plus two for the batch's bookkeeping, each an fsync under the default
  `durable` class. Measured on a three-member cluster running 0.19.1:
  `kimmy_commits` and `kimmy_fsyncs` rose one for one per replicated
  document, a 1,024-entry sync batch took about 145 s to apply, and
  replication ran at 8–13 documents a second — 1,000 documents converged in
  78.7 s, 4,000 in 492.6 s. Consecutive document entries in a batch now share
  one write transaction, and the witnessed and coverage vectors are raised in
  that same transaction, so a batch with no schema change in it is one commit
  and one fsync; a schema change in a batch ends the transaction and the
  documents after it start another. Replication throughput is no longer bound
  by one fsync per document. What an operator sees: on replicas
  `kimmy_commits` and `kimmy_fsyncs` rise per batch rather than per document,
  so a dashboard that read a replica's commit rate as its document rate reads a
  much smaller number — `kimmy_replication_lag_seconds` and the `cluster.sync`
  span's `applied` are the document-rate figures — and a local write on a
  replica may wait for a whole batch to apply rather than for one entry. A
  replica also publishes a batch to change streams in one burst after it
  commits, and the live feed's ring holds 1,024 events — the same as a full
  batch — so a full batch that also mints a unique-violation entry can overrun
  a subscriber that is not keeping up in one go; it resumes from the oplog and
  loses nothing. ADR-119.

- **A `let` variable written into a `$lookup` sub-pipeline `$match` is now
  refused instead of silently matching nothing.** `docs/aggregation.md` said
  a `$$oid` in a sub-pipeline `$match` was refused; in fact
  `{$match: {_id: "$$oid"}}` was read as the literal five-character string,
  matched no document, and the join came back as an empty array on every
  input with a 200 — an empty result indistinguishable from a real one. Any
  string value beginning with `$$`, at any depth of a sub-pipeline `$match`
  (a plain equality, `$in`, `$elemMatch`, `$and`/`$or`/`$nor`, a `$regex`
  pattern), is now a 400 `bad_request` naming the variable, with or without a
  `let`, and in a nested `$lookup` too. The subtree under `$expr` is unchanged
  — it already refused an unknown variable. A top-level `$match` and a `find`
  filter are unchanged as well: there `"$$oid"` is the literal string a
  stored document may hold. Write the correlation as the docs show — bind the
  variable in an `$addFields` stage and `$match` on the computed field.
  `docs/deviations.md`.

- **Update operators apply in the order the request wrote them, and a
  document's fields are stored in the order they arrived.** The query
  language promised that two operators on one path apply in the order
  written and the last one wins, and its parser did that — but every request
  body was decoded into a JSON map that sorted its keys, so over HTTP and MCP
  the operators ran alphabetically whatever the body said: `{"$set": {"a":
  1}, "$inc": {"a": 5}}` on `a: 0` left `1` when it should leave `6`, and
  `{"$min": {"a": 3}, "$max": {"a": 10}}` on `a: 5` left `3` instead of `10`.
  The same sort was applied to every stored document's fields, so `{"zeta":
  1, "alpha": 2}` read back as `{"alpha": 2, "zeta": 1}`, and to a sort
  document's keys, so `{"sort": {"b": 1, "a": 1}}` sorted by `a` first. The
  JSON boundary now keeps the key order it is given, as MongoDB does. What
  changes for a client: an update that names one path twice gets the order it
  wrote, not the alphabetical one; a multi-key sort written out of
  alphabetical order now means what it says; documents written from this
  release on keep their field order, with `_id` first whatever the body said
  (a replace used to put it last), while documents stored earlier keep the
  sorted order they were written with until they are rewritten; and an
  inclusion projection answers in the document's field order, as MongoDB
  does, rather than the projection's. Whole-document comparison — `{"a":
  {"x": 1, "y": 2}}` as an equality filter, `$in` over documents — is
  field-order sensitive as it always was in the comparator and as it is in
  MongoDB; before, both sides had been sorted, so it was order-insensitive by
  accident, and a document stored before this release matches such a filter
  only when the filter is spelled in alphabetical order.
  A client whose JSON encoder does not preserve insertion order gets whichever
  order its encoder emitted; `docs/deviations.md` says how to serialise
  deliberately. ADR-120.

## 0.19.1 - 2026-09-02

### Changed

- **`DEEPINFRA_API_KEY` is on the default provider key allowlist.** 0.19.0's
  `vector.provider.allowed_key_env` defaulted to the three dialects' own
  variables and `KIMMY_PROVIDER_*`, which left out the variable the docs use
  for DeepInfra — a documented host of the `open_ai` dialect — so a collection
  configured the way `docs/vectors.md` shows was refused by name unless the
  operator listed it. The default now admits it too. Operators who set
  `allowed_key_env` explicitly are unaffected; the setting replaces the
  default rather than extending it. ADR-115, amended.

### Fixed

- **The server is no longer several times slower under concurrent clients
  than the same code linked against glibc.** Every release binary is a static
  musl build, and since 0.17.0 the container ships that same file; a musl
  binary that sets no allocator runs on musl's malloc, which serialises every
  allocation on one lock. Measured against the glibc build the container
  shipped before 0.17.0, at eight clients a paged `find` ran at 477 requests a
  second instead of 6,381, `count` at 19 instead of 171 and point reads at
  18,345 instead of 45,116, with p99 latencies three to eight times longer;
  at one client the gap was within 30%. `kimmyd` now sets mimalloc as its
  global allocator on every target, which recovers all of it and passes the
  glibc figures (8,289, 201 and 48,217 in the same cells). The cost is
  resident memory: under a burst of concurrent writes the node's peak was
  about twice the glibc binary's and four times the musl binary's, retained
  rather than in use, so a container sized tightly to the old peak wants
  headroom — `docs/operations.md` has the figure. ADR-117; the table and its
  conditions are in `docs/benchmarks.md`.

## 0.19.0 - 2026-09-01

A minor when it ships, not a patch. Nothing changes on the wire, on disk or
in the `/v1` API, members of this version and 0.18.0 replicate to each other,
and the roll is an ordinary one — but two things a 0.18.0 node accepted are
refused or answered differently now, and the pre-1.0 policy puts both behind
a `0.MINOR` bump. A vector configuration that names a private endpoint, or a
key variable the node has not listed, is refused; that reaches anyone running
Ollama or llama.cpp on `localhost` or the LAN, and the fix is one line of
`kimmy.toml`. And an aggregation expression path that crosses an array now
returns the array MongoDB returns, not its first element.

### Security

- **An embedding provider can no longer be pointed at the node's own secrets
  or its own network.** A collection's vector configuration names an endpoint
  and the environment variable holding its key, and the provider sent that
  variable's value to that endpoint; the only check was the URL's scheme. So
  anyone holding `ddl` on a collection could name `KIMMY_JWT_SECRET` as the
  key, point the endpoint at themselves, insert one document, and be sent the
  node's token-signing secret — or reach anything on the node's network, the
  hole the webhook address policy closed for webhooks and never applied here.
  ADR-115.

  Three rules now, all the operator's. Every `KIMMY_*` variable other than
  `KIMMY_PROVIDER_*` is refused as a provider's key by name, and no setting
  can allow one — listing one stops the node at startup. Every other variable
  must be in `vector.provider.allowed_key_env` (exact names or a prefix with
  one trailing `*`; default `OPENAI_API_KEY`, `COHERE_API_KEY`,
  `GEMINI_API_KEY`, `KIMMY_PROVIDER_*`). The endpoint is held to the webhook
  address policy under `vector.provider.allowed_hosts`, resolved and every
  address checked, and the provider's client checks again at connect time and
  follows no redirect. A refused configuration is a `400` naming the variable
  or the host, never a value, and the same checks run again when the worker
  builds the provider, because a configuration also arrives by replication.

  **The one thing to change: an Ollama or llama.cpp on `localhost` or a LAN
  address now needs its host in `vector.provider.allowed_hosts`.** Hosted
  providers at their default endpoints under their documented variables need
  nothing. Configuring or disabling embeddings now writes an audit record with
  the provider kind, the endpoint host or profile name, and the key variable's
  name. Operators who granted `ddl` to anyone but themselves should rotate
  `KIMMY_JWT_SECRET` (`auth.jwt_previous_secret` makes that a rolling change)
  and `KIMMY_CLUSTER_SECRET` after upgrading.

### Changed

- **Providers can be defined server-side, and a node can insist on them.**
  `[vector.providers.<name>]` in `kimmy.toml` defines a provider — endpoint,
  model, key variable — and a collection uses it as
  `{"kind": "profile", "name": "<name>"}`, carrying the name and nothing else.
  `vector.provider.endpoints_locked = true` makes `profile`, `byo` and `local`
  the only kinds a collection may configure, so the places a node sends text
  are exactly the ones its operator wrote down. Profiles are held to the same
  key and address rules at startup and by `kimmyd check-config`. ADR-115.
- The egress address policy moved from `kimmy-api` into its own crate,
  `kimmy-egress`, so webhooks and providers share one denylist. No change to
  webhook behaviour; a refusal now says which subsystem and which setting.

### Fixed

- **A field path through an array is now the array of what it found.**
  `"$items.sku"` over `items: [{sku: "a"}, {sku: "b"}]` evaluated to `"a"`;
  it is `["a", "b"]` now, as it is in MongoDB, in every place an expression
  is taken: `$project`, `$addFields`, `$replaceRoot`, a `$group` key or
  accumulator argument, `$expr`, and a path into `$$ROOT` or a variable.
  Elements that are not documents or lack the field are skipped, each array
  crossed adds one level (`$a.b` over `a: [{b: [1, 2]}, {b: 3}]` is
  `[[1, 2], 3]`), and a numeric segment names a field, never a position.
  **Results change for any pipeline that read such a path and relied on
  getting one value:** `$group: {_id: "$items.sku"}` buckets by the whole
  array rather than by the first element's sku, `$push` of it collects
  arrays, and `{$size: "$items.sku"}` — which was an error — counts. The
  `$map` form the docs recommended still works and returns the same thing.
  `$unwind`, `$sort` and `$lookup`'s `localField`/`foreignField` name a field
  rather than compute one and are unchanged. ADR-116; the deviations entry
  that recorded the old behaviour is gone.
- A client that keeps sending an oversized request body now receives the
  `413 payload_too_large` refusal instead of a connection reset. The server
  used to close on the unread remainder of the body, and the reset that
  answered the bytes still in flight could discard the response before the
  client read it — on macOS it did. The remainder is now read and discarded
  first, bounded by the declared `Content-Length`, a 4 MiB cap and two
  seconds; a client further over than that is closed on as before.

## 0.18.0 - 2026-08-31

A minor rather than a patch, and one that only ever gives an operator back
something the last release took away. 0.17.0 began refusing federated access
tokens that live longer than fifteen minutes; this removes that refusal and the
setting behind it. Nothing on the wire, on disk or in the `/v1` API moved,
0.18.0 and 0.17.0 members replicate to each other, and the roll is an ordinary
one.

**No token that worked under 0.17.0 is refused now, and nothing needs changing
at your identity provider.** The one thing to check before upgrading is where
you set `max_token_lifetime_secs`, if you set it at all: in `kimmy.toml` or on
the command line it has to come out or the node will not start, while
`KIMMY_OIDC_MAX_TOKEN_LIFETIME_SECS` in an environment block can be left where
it is and is ignored. The entry below says why the three differ, and why
clearing the variable *before* you upgrade is the one thing not to do.

If you are upgrading from 0.16.x, read 0.17.0's notes as well — its two startup
refusals still apply, and its third item does not.

### Removed

- **The maximum federated token lifetime, and everything that served it.**
  `auth.oidc.max_token_lifetime_secs`, `--oidc-max-token-lifetime-secs`,
  `KIMMY_OIDC_MAX_TOKEN_LIFETIME_SECS`, the two 401 refusals and the startup
  range check are all gone. **A federated access token of any lifetime now
  verifies, including one with no `iat`.** ADR-112 supersedes ADR-096, which
  shipped one release ago and is marked superseded in place.

  The refusal turned a correctly configured identity provider into a total
  authentication outage on upgrade. Okta, Google and Entra ID default access
  tokens to about an hour and Auth0 defaults an API's to a day — every one of
  them over the 900-second default. Worse, nothing could predict it: the
  lifetime belongs to the provider and arrives only with a real token, so
  `check-config` passed, the node started, the startup summary said nothing,
  and then every federated request was refused. And the thing being refused was
  the operator's own provider configuration, which is theirs to set and which
  serves their other systems too. No comparable product does this.

  The window ADR-096 was bounding is real and unchanged: a revocation at the
  provider is honoured here when the token expires, so **your provider's
  access-token lifetime is your revocation window**. That is now stated in
  [docs/security.md](docs/security.md) and set where it belongs, at the
  provider, where it also protects everything else those tokens reach.

  **Upgrading — the three ways of setting it behave differently, so there is no
  single instruction:**
  - A `kimmy.toml` that sets `max_token_lifetime_secs` **will not start**; the
    key must be removed. Configuration denies unknown fields.
  - A `--oidc-max-token-lifetime-secs` flag in a unit file or entrypoint
    **will not start**; it must be removed.
  - `KIMMY_OIDC_MAX_TOKEN_LIFETIME_SECS` **may be left set** and is ignored.
    Nothing declares the variable any more, so nothing reads it. Do not clear
    it *before* upgrading: on the previous release that reverts the node to the
    900-second default and causes the outage this release removes.

  Nobody needs to change anything at their provider, and no token that worked
  before is refused now.

### Fixed

- **The 0.17.0 upgrade note undercounted what to check.** It named two
  configurations refused on upgrade and the token lifetime was a third, with
  the distinction that matters left unsaid: the other two are refused at
  startup and `check-config` catches them, while this one is refused at
  request time and no check on this node can see the provider's lifetime in
  advance. 0.17.0's section below says so now — which matters to anyone
  upgrading from 0.16.x, who reads it on the way past.
- **Seven rows in [docs/threat-model.md](docs/threat-model.md) still marked
  controls "next release" that shipped in 0.17.0** — the HS256 32-byte floor
  and the placeholder-secret refusal (ADR-093), `auth.jwt_previous_secret`
  (ADR-101), `auth.local.login` and `auth.oidc.subject_claim` (ADR-100), the
  request limits (ADR-099) and `auth.oidc.max_token_lifetime_secs` (ADR-096).
  A marker left up reads as a control the operator does not have yet, which is
  the wrong direction for a threat model to be wrong in. ADR-110 already said
  the markers had to be swept on release; a test now refuses a dated release
  that still carries one, so the convention is checked rather than remembered.

## 0.17.0 - 2026-08-31

A minor when it ships, not a patch. Nothing changes on the wire, on disk or
in the `/v1` API, members of this version and 0.16.x replicate to each other,
and the upgrade is an ordinary rolling one — but three configurations that
worked under 0.16.x are refused now, and the pre-1.0 policy puts a refusal of
that kind behind a `0.MINOR` bump.

**Two are refused at startup, and `kimmyd check-config` against the new binary
answers both without starting anything:** a `jwt_secret` of 16 to 31 bytes must
be replaced with one of 32 or more (rotating it ends every session once, on
every node at the same time), and a node reachable from the network must not be
running on one of this repository's own example secrets.

**The third is refused at request time, and no check on this node can see it in
advance.** `auth.oidc.max_token_lifetime_secs` (below) refuses any federated
access token whose own `exp − iat` exceeds 900 seconds. The lifetime is the
*provider's* to choose and arrives only with a real token, so `check-config`
passes, the node starts, the startup banner says nothing, and every federated
request 401s from the first one. A provider minting hour-long tokens — the
default for Okta, Google and Entra ID, and a day for Auth0 — turns a working
federation into a total authentication outage on upgrade. **Before upgrading,
read the access-token lifetime your provider mints for this resource** and
either shorten it there or set `KIMMY_OIDC_MAX_TOKEN_LIFETIME_SECS` to
something that admits it. This is the one item in the release that a careful
operator can do everything else right and still be caught by.

**If you are upgrading past 0.17.0, skip this paragraph:** the setting and the
refusal were removed in the next release, so there is nothing to configure. See
that release's notes for what to do with a value you have already set.

Nothing else asks anything of an operator: the rest is additive query, search
and configuration surface — the entries below say what — along with settings
whose defaults are meant to be left alone, and documentation corrections.

### Added

- **`$setOnInsert`.** Fields written only to the document an upsert creates,
  and left alone on a match — the created-at idiom `{$setOnInsert: {created:
  t}, $inc: {n: 1}}` on `find_and_modify` with `upsert: true`. The inserted
  document is the filter's equalities, then `$setOnInsert`, then the other
  operators. A `$setOnInsert` path that another operator in the same update
  also writes — the same path, a prefix or an extension of it, or a
  `$rename`'s destination — is refused with a `400`, as MongoDB refuses it.
  Other operator pairs are still applied in order rather than checked; the
  reason that stays a non-change is in `docs/deviations.md`.
- **`$push` modifiers `$position`, `$sort` and `$slice`** alongside `$each`,
  applied in that order: insert at an index (negative from the end), order
  whole elements by `1` / `-1` or document elements by a `{field: direction}`
  specification using the engine's canonical comparison, then keep the first
  `n` or last `-n`. `{$each: [x], $sort: {t: 1}, $slice: -100}` is a capped,
  ordered history in one write. A modifier without `$each`, or a clause
  `$push` does not know, is an error rather than a value pushed literally.
  `$addToSet` takes `$each` and refuses the other three, which have no
  meaning on a set.
- **`[vector.batch]`** — `max_chunks` (32), `max_tokens` (32768, estimated)
  and `max_wait_ms` (100) bound one embedding provider call. Process-level
  rather than per collection, because they describe the round trip this
  node makes and not the collection; documented in `kimmy.example.toml` and
  [docs/operations.md](docs/operations.md#settings).
- **`$expr` in filters.** `{$expr: <aggregation expression>}` is a filter
  clause everywhere a filter is taken — `find`, `count`, `update`, `delete`,
  `find_and_modify`, `$match`, the vector pre-filter and the MCP tools. The
  expression is evaluated against the whole document and the clause matches
  when the result is truthy, so `{$expr: {$gt: ["$spent", "$budget"]}}` is
  the over-budget query that previously needed an aggregation, and `{$expr:
  {$gt: [{$multiply: ["$qty", "$price"]}, 100]}}` computes on the way. The
  whole expression operator set is available. Comparison operators inside
  `$expr` are the *expression* ones — canonical cross-type order, arrays
  compared whole — which differ from the filter operators in the cases
  `docs/query-language.md` sets side by side. `$expr` is never indexable; an
  indexable clause beside it still plans, and `explain` reports which. An
  expression that cannot be evaluated for a particular document (a type
  violation) makes that document a non-match rather than failing the request;
  that and one deliberate leniency are recorded in `docs/deviations.md`.
  ADR-106.
- **Variables in expressions.** `$$ROOT` and `$$CURRENT` name the document;
  `{$let: {vars: {...}, in: <expr>}}` binds names for its body; `$$name.path`
  reads into a variable's value. Scopes nest and shadow lexically. A `$$name`
  that nothing binds is a `400` at parse time, before any document is read,
  rather than a null in every row.
- **Array expression operators.** `$size`, `$arrayElemAt` (negative from the
  end, null out of range), `$first`, `$last`, `$slice` (two- and three-argument
  forms), `$concatArrays`, `$in` (expression form, `[value, array]`),
  `$indexOfArray`, `$isArray`, `$reverseArray`, `$range` (capped at 100,000
  elements), and the three that iterate with a bound variable: `$filter`
  (`input`, `as`, `cond`, optional `limit`), `$map` (`input`, `as`, `in`) and
  `$reduce` (`input`, `initialValue`, `in` with `$$value` and `$$this`). Null or
  a missing field yields null throughout; any other non-array is an error.
  Four places where that is more lenient than MongoDB are recorded in
  `docs/deviations.md`.
- **`$lookup` `let`/`pipeline` form.** `{$lookup: {from, let: {name: <expr over
  the local document>}, pipeline: [<stages over the foreign collection>], as}}`.
  The `let` is evaluated per input document and visible as `$$name` in every
  stage of the sub-pipeline, `$$ROOT` there is the foreign document, and a
  nested `$lookup` inside the sub-pipeline sees the outer `let` too. The
  foreign collection is read once; a leading `$match` in the sub-pipeline is
  applied once before the per-document loop. This form is O(local × foreign)
  by construction — `docs/aggregation.md` says when to prefer the
  `localField`/`foreignField` form, which remains a single pass. Authorized
  against `from` exactly as the equality form is. Carrying both forms in one
  stage is refused.
- **`weights` and `min_overlap` on `hybrid_search`.** Measured on a corpus of
  short conversational documents, hybrid search recalled roughly a third less
  than plain vector search on the same queries, for every one of eight
  embedding models. The lexical half ranks by term overlap, and on documents
  of a sentence or two nearly every candidate shares a word with the query,
  so that ranking is close to random — and equal-weight reciprocal rank
  fusion gave it the same say as the dense rank. `weights`
  (`{ "dense": w, "lexical": w }`, both `>= 0`, not both zero) scales each
  half's contribution; `min_overlap` (`>= 1`) is the number of distinct query
  terms a chunk must contain before it counts as lexical evidence, and a
  document it removes from the lexical half keeps whatever the dense half
  gave it. Defaults are `{1, 1}` and `1`: plain RRF, as before. The MCP
  `hybrid_search` tool and `kimmy hybrid-search` (`--dense-weight`,
  `--lexical-weight`, `--min-overlap`) take the same controls. ADR-094.
- **`auth.oidc.max_token_lifetime_secs`** (`KIMMY_OIDC_MAX_TOKEN_LIFETIME_SECS`),
  default `900`: a federated token whose own `exp − iat` exceeds it is refused,
  as is one with no `iat`. A federated principal's role membership is frozen in
  its access token, so a revocation at the provider was honoured only when the
  token expired — for however long the provider had chosen (ADR-073). This
  bounds that window from this side. The refusal is a 401 whose
  `WWW-Authenticate` challenge names the limit in seconds and nothing about the
  token. **Before upgrading, check the access-token lifetime your provider
  mints for this resource:** at or below 900 seconds nothing changes; above it,
  shorten it at the provider or raise the limit knowingly. Refused outside
  1–86400; a raised limit is printed in the startup summary. ADR-096.
- **`server.request_timeout_secs`** (default `30`, `KIMMY_REQUEST_TIMEOUT_SECS`).
  A deadline on every REST route that answers with a document. A request
  still *waiting* at the deadline — for the rest of its body, or for an
  embedding provider — is abandoned and answered **`503`** with the new error
  code **`timeout`** (`retry: wait`). It does not cut short storage work
  already running: a scan, a bulk insert, an index backfill or a database drop
  completes and is answered with its result, so it is not a query timeout and
  none of those needed an exemption. The change-stream upgrade
  (`/v1/db/{db}/coll/{coll}/watch`) and `/mcp` answer with a connection and
  carry no deadline.
- **`server.max_body_bytes`** (default `2097152`, `KIMMY_MAX_BODY_BYTES`). The
  request body ceiling, previously axum's fixed 2 MiB, as a setting. Over it,
  `413 payload_too_large` as before. `/mcp` keeps rmcp's own 4 MiB limit.
- **`server.rate_limit.per_principal`** and **`per_principal_window_secs`**
  (defaults `0` — off — and `60`; `KIMMY_RATE_LIMIT_PER_PRINCIPAL`,
  `KIMMY_RATE_LIMIT_PER_PRINCIPAL_WINDOW_SECS`). A second token bucket, keyed
  on the authenticated principal — a local user by name, a federated identity
  by issuer and subject — checked after the token is verified on every route
  that takes one, REST, `/mcp` and change streams alike. Over it, `429` with
  `Retry-After`, the same response the login limiter gives; a client should
  now treat a `429` as possible on any authenticated call. The key map shares
  `max_tracked_keys` with the login limiters. The documentation offers `3000`
  over `60` seconds as a starting point and says what it is relative to.
- **`kimmy_rate_limited_principal_total`** on `/metrics` (and
  `kimmy.rate_limited.principal` over OTLP): the part of
  `kimmy_rate_limited_total` refused by the per-principal limit. A sibling
  series rather than a label, so the existing series is byte-for-byte what it
  was.
- `check-config` refuses `request_timeout_secs = 0`, `max_body_bytes = 0`, and
  a per-principal window of `0` with a non-zero burst, by name.
- **`auth.local.login`** (`KIMMY_LOCAL_LOGIN`, `--local-login`): `always`,
  `loopback_only` or `disabled`. Under `loopback_only`, `POST /v1/auth/login`
  and `POST /v1/auth/refresh` answer only a connection whose peer address is
  loopback and refuse everyone else with a 403 carrying the `forbidden` code;
  under `disabled` both answer 404. The mode governs the *minting* of local
  tokens: a local token already issued keeps verifying under every mode,
  federated tokens are untouched, and the break-glass root stays reachable
  from the node's own host under `loopback_only`. Startup refuses `disabled`
  unless `auth.oidc` is configured, because a node with neither could
  authenticate nobody. The startup summary and `check-config` name the mode;
  `kimmy login <user>` explains a 403 or 404 from the login route rather than
  printing it bare.
- **`auth.oidc.subject_claim`** (`KIMMY_OIDC_SUBJECT_CLAIM`,
  `--oidc-subject-claim`): a claim — `preferred_username`, `email`, `upn` —
  whose string value is carried as a federated principal's *display* name.
  `GET /v1/auth/whoami` gains a required `display` field (the claim's value,
  or the subject when the claim is absent, not a string, or not configured),
  and an audit record gains a `display` field when the value differs from
  `user`. Display only: `sub` remains the identity for authorization, role
  resolution, rate limiting and every comparison the server makes, because
  an email is mutable and not unique across providers. A subject whose email
  changes keeps its roles.
- **`auth.jwt_previous_secret` (`KIMMY_JWT_PREVIOUS_SECRET`,
  `--jwt-previous-secret`): a two-key window for rotating `jwt_secret`.**
  Tokens are always signed with `jwt_secret`; a token is accepted if either
  secret verifies it, the current one tried first. Rotate by moving the old
  value to `jwt_previous_secret`, putting the new one in `jwt_secret`, rolling
  every node, waiting one `token_ttl_secs`, and removing the previous secret.
  The node logs an `info` at startup naming that deadline and one `warn` when
  it passes (counted from process start; not persisted across restarts). The
  previous secret is held to the same length floor as the current one and to
  the same placeholder refusal off loopback, must
  differ from it, and every refusal is `check-config`'s too; the startup summary
  says `jwt_previous_secret=set` and never the value. Rotation does not revoke
  — the token version still does that, identically for a token the previous
  secret verified — and `cluster_secret` is not covered. ADR-101; procedure in
  `docs/security.md`.
- **`describe` reports the node's durability class.** `GET
  /v1/db/{db}/coll/{coll}/describe` — and through it the MCP
  `describe_collection` tool — carries `nodeDurability`: `durable` or
  `coalesced`, the same value `GET /v1/version` reports as `durability`
  (ADR-088). It is a fact about the node that answered, not about the
  collection, which is what the name says; it is on `describe` because that
  is the one call a client makes before writing, and it said everything
  about a collection except what an acknowledged write to it means.
- **Positional update paths and `arrayFilters`.** An update path may contain
  `$[]` (every element) and `$[<identifier>]` (the elements an `arrayFilters`
  entry on the request selects): `{"$set": {"items.$[line].shipped": true}}`
  with `"arrayFilters": [{"line.sku": "gasket"}]` marks one line item shipped
  and touches nothing else, so a concurrent update to another field survives
  where a whole-document replacement would have lost it. A filter takes any
  filter operator, tests several fields of the same element, addresses scalar
  elements through a bare identifier, and nests
  (`orders.$[o].items.$[i].qty`). Every operator that takes a path accepts
  one except `$rename`; `$unset` of an element leaves `null` in its place.
  The field is `arrayFilters` on `update` and `find_and_modify`, on the MCP
  `update` tool, `kimmy update --array-filters`, `UpdateOptions` in the Rust
  and Go clients and `array_filters=` in Python; the conformance suite gains a
  scenario for it. MongoDB's `$` — the element the query matched — is not
  implemented and is refused with a message naming the replacement; ADR-104
  and `docs/deviations.md` say why.

- **Build provenance for the container image, verifiable with `gh`.** The
  release workflow records a signed SLSA provenance attestation against the
  image manifest's digest — keyless, through Sigstore, under the workflow
  run's own identity — so that
  `gh attestation verify oci://ghcr.io/titusai-io/kimmydb:<version> -R titusai-io/kimmydb`
  proves the image was built by this repository's release workflow at the
  tagged commit. One caveat, stated plainly: GitHub issues attestations for a
  private repository only on an Enterprise Cloud plan, so the step is
  conditional on the repository being public, no release made before that
  carries one, and the release archives are switched on at the same moment
  (`dist-workspace.toml`). The commands, and what a successful verification
  shows, are in [Verifying a release](docs/operations.md#verifying-a-release).
  The dependency policy (`deny.toml`), the update cadence, and the licensing
  boundary check are described under
  [Supply chain](docs/security.md#supply-chain); ADR-108 records the decision.
- **`vector.index_cache.max_bytes`** bounds the HNSW graphs a node keeps in
  memory across its vector collections — 512 MiB by default, `0` for the old
  unbounded behaviour. A graph costs about `dim × 4 + 5,000` bytes per chunk
  (6.5 KB at 384 dimensions, 11 KB at 1,536 — measured, and about twice what
  the vector alone suggests) and was kept for the life of the process once its
  collection had been searched. Past the budget the least recently searched
  graphs are evicted and their collections pay a snapshot reload, or a
  rebuild, on their next search; a single graph larger than the whole budget
  is held anyway, with a warning, because a search is never refused over
  memory. `/metrics` gains `kimmy_vector_index_cache_bytes`, the resident
  total by the same estimate (ADR-103).

- **A CycloneDX SBOM per binary per target, on every release.** Beside each
  `kimmyd-<target>.tar.xz` and `kimmy-cli-<target>.tar.xz` on the Release
  page is a `<name>.cdx.json` (CycloneDX 1.5) listing every crate compiled
  into that binary — versions, licences, package hashes and the dependency
  graph — with a `.sha256` beside it. Feed it to whatever already scans your
  dependencies (`grype sbom:…`, `osv-scanner --sbom …`, Dependency-Track)
  without pulling the image or building from source. Generated from
  `Cargo.lock` at the release commit by `scripts/sbom.sh` inside the release
  workflow (ADR-110); [Security › Software bill of materials](docs/security.md#software-bill-of-materials)
  says how to verify and consume one.
- **A written threat model**, [`docs/threat-model.md`](docs/threat-model.md):
  the assets, every trust boundary with its threats and the control in place
  for each — naming the file the control lives in — what is explicitly not
  defended against, and the operational assumptions the controls rest on.
  Nothing in it is new behaviour; it is the security model written down in
  one place and checked against the code. The FIPS position is stated there
  too: `aws-lc-rs` has a validated mode, this build uses `ring`, and no FIPS
  claim is made.
- **Type conversion expressions.** `$convert: {input, to, onError?, onNull?}`
  with `to` as a type name or numeric BSON code, and the shorthands
  `$toString`, `$toInt`, `$toLong`, `$toDouble`, `$toBool`, `$toDate` and
  `$toObjectId`. Null or missing input is null (or `onNull`); a value with no
  conversion is a `400` naming both types (or `onError`); integers are refused
  out of range rather than wrapped; strings are parsed strictly; a date
  converts to and from epoch milliseconds and to and from ISO 8601 text. The
  two shapes it exists for: a `$lookup` whose keys differ in type across
  collections, and a `$group` by a date that was stored as a string. `decimal`
  is refused, because `Decimal128` has no exact key encoding here (ADR-005).
- **`$mod` in filters.** `{field: {$mod: [divisor, remainder]}}`, with
  MongoDB's rules: numeric values only, doubles truncated toward zero, the
  remainder keeping the dividend's sign, arrays matched element-wise, a zero
  divisor refused at parse. Never index-eligible; an equality or range beside
  it still plans.
- **`$pullAll`.** Removes every element equal to any value in the given list,
  by the same canonical equality `$pull` uses. A missing field is a no-op; a
  non-array field is a `400`.

### Changed

- **The HS256 signing key must be at least 32 bytes; it was 16.** RFC 7518
  §3.2 asks for a key no shorter than the hash's output, 256 bits, and a
  short key shared by every node of a cluster is the one weakness a single
  captured token is enough to attack offline. `TokenIssuer` and
  `check-config` refuse the same values, and the error names the floor.
  A secret of 16–31 bytes has to be rotated before the upgrade; the docs,
  the example configuration and the quick starts say 32 now (ADR-093).
- **Placeholder secrets are refused off loopback.** A node whose HTTP
  listener — or, with clustering on, whose cluster listener — binds anything
  other than a loopback address refuses to start when `auth.root_password`,
  `auth.jwt_secret`, `auth.jwt_previous_secret` or `cluster.cluster_secret`
  is one of the values this
  repository's own examples use: `changeme`, `change-me`, `hunter2`, the
  defaults the compose file used to fall back to, the commented-out lines in
  `kimmy.example.toml`, and the obvious words (`password`, `secret`, `root`,
  …; the full list is `PLACEHOLDER_SECRETS` in `kimmyd`). The error names
  the setting and never the value. On `127.0.0.1` the same values are
  accepted, so local development and the examples still run unchanged
  (ADR-093).
- **`docker-compose.yml` no longer supplies default secrets.** Its
  `KIMMY_ROOT_PASSWORD`, `KIMMY_JWT_SECRET` and `KIMMY_CLUSTER_SECRET` were
  placeholders, and inside a container the node listens on every interface,
  so the file would now start nothing. Compose stops at `up` and names the
  missing variable; a `.env` beside the file (gitignored) or the environment
  supplies them, and the file says how to generate each.
- **Quick starts generate their secrets.** The README and the operations
  guide ran the container with `change-me` and a 20-byte signing key; both
  would be refused now, so the commands generate a root password and a key
  with `openssl rand` and the login line reads the password back from the
  environment.
- **The security guide states what a local token is**: a signed,
  unencrypted, readable grant list. Anyone holding one can read its user,
  grants, roles and expiry without the secret; the secret provides integrity,
  and confidentiality comes from TLS and from handling the token as a
  credential.
- **The embedding worker batches provider calls across documents**
  ([ADR-095](docs/decisions.md)). It used to send one document's chunks per
  call, so a document short enough to be one chunk paid a whole round trip
  by itself: measured against a CPU llama.cpp server, 32 calls of one short
  input took 394 ms and one call of 32 took 18 ms, and a live ingest arriving
  a little faster than that per-document floor grew its backlog without
  bound. The worker now fills a call from consecutive documents of the same
  collection, on the streaming path and in a backfill alike, up to the
  bounds above. The storage write is still one per document, the oplog
  position is still recorded after the work, and a batch that fails
  permanently is taken apart so the one document at fault is skipped and
  named while the rest land. `kimmy_embed_documents_total` and
  `kimmy_embed_chunks_total` count what they always did;
  `kimmy_embed_provider_requests_total` now climbs more slowly than chunks,
  and chunks over requests is the batch size achieved.
- **A sorted `find` holds at most 10,000 documents: `skip + limit`.** Beyond
  that it is refused with `400` and a message saying how to page instead —
  sort by `_id` and follow `nextCursor`, or narrow the filter on the sort
  field to where the last page ended. An unsorted `find`, or one sorted by
  `{"_id": 1}`, holds only its page and keeps its unbounded `skip`. Refused
  rather than clamped because a clamped `skip` would return a different page
  and say nothing.
- **`explain` reports `indexEntriesRead`** when an index answered a read: how
  much of the index the query touched, as distinct from `documentsExamined`.
  Additive; absent for a scan, an `idLookup`, and for filtered writes.
- **A graph is built off the index-cache lock.** It was built while holding
  the lock every collection's entry lives in, so one collection's rebuild —
  4 s at 4,000 vectors, minutes at tens of thousands — stalled vector and
  hybrid search on every collection the node serves for that long, and did so
  on an async worker thread. The lock is now held to look and to install; the
  build runs under a per-collection lock on a thread the runtime is told
  about, as a storage commit's fsync has been since 0.16.2; and concurrent
  searches on the collection being built take the previous graph, or wait for
  that one build rather than starting a duplicate.
- **A build holds less.** It read every chunk record whole — text included —
  and kept the lot until its reachability probe had finished, so a rebuild's
  peak was the graph plus a copy of the shadow collection, every staleness
  window under writes and up to three times when a build was discarded. It
  now reads only keys and vectors, frees each vector as the graph takes it,
  and probes with a 128-vector sample copied out first.
- **A search `filter` uses secondary indexes, and a selective one is joined
  the other way round.** `vector_search` and `hybrid_search` evaluated
  `filter` by scanning the source collection and keeping every matching id,
  whatever indexes existed. The filter now runs through the query planner —
  primary key, secondary index or scan, with the same recheck `find`
  applies — and keeps only the ids, a page at a time. When it admits at most
  1,000 documents the search reads those documents' chunks by key and scores
  them exactly, instead of searching everything and discarding what the
  filter excluded; above that it searches as before and discards. The hits
  are the same either way, and for a selective filter they are now exact
  where the graph walk could previously come back with fewer than `k`.
  [docs/vectors.md](docs/vectors.md#search) describes the rule; ADR-102 the
  reasoning.
- **The exact and lexical search paths hold only the top `k`.** The exact
  vector path — collections under 500 chunks, the `dot` metric, a failed
  graph build — and the lexical half of `hybrid_search` built a hit, text
  included, for every chunk they scored and sorted the lot. Both now keep a
  bounded set of the best `k` as chunks arrive, with the per-document cap
  applied on the way in, so a search over a large shadow collection costs
  memory proportional to `k`. Ties on score are ordered by chunk key rather
  than by scan order: stable either way, but a different order for exact
  ties.
- **Reading one document's vectors no longer scans the shadow collection.**
  A document's chunks are one contiguous run under its id, and
  `GET .../docs/{id}/vectors`, the write of a document's vectors and the
  embedding worker's staleness check now read that run rather than every
  record in the shadow. Same results; the cost is the document's chunk count
  instead of the collection's.
- **A pipeline's leading `$match` uses indexes, and the ceiling is measured
  after it.** `aggregate` now reads its source through the same planner-backed
  scan `find` uses, with the first `$match` stage — or the first several,
  merged — as the scan's filter. An indexed equality, range or `$in` there
  reads its candidates rather than the whole collection, and the
  100,000-document limit applies to what the `$match` admits, so a pipeline
  over a larger collection runs when its leading `$match` is selective enough.
  Only the leading `$match` is pushed down; a `$match` after any other stage
  runs where it was written, on what that stage produced, so results are
  unchanged with or without an index (ADR-109). The refusal for an oversized
  source names the leading `$match` when there is one.

### Fixed

- **`docs/query-language.md` no longer lists the aggregation pipeline and
  index-backed `$in` as planned.** Both have shipped — the pipeline has its own
  page — and the "Not implemented" table had not been updated to say so.
- **A restarted member no longer names its converged peers stale on its
  first round.** On a roll, half a second after a member came back, its
  first sync round logged `peer trails this node by more than tombstone
  retention … a stale rejoiner should be reset, not merged` for *both*
  peers, `behind_secs` reading the time since the previous roll, and
  withdrew it five seconds later. The peers were converged and had never
  been away; the member had just written its topology record after 36
  hours of writing nothing, and the span between that write and the
  previous one is what the measure read. The verdict now also requires that
  the peer lack something retention has removed here at that origin — a
  peer that can still be served every entry it lacks has nothing to
  resurrect. A genuinely stale peer is still named, on the first round that
  sees it, with the same `behind_secs` and the same `staleSince` /
  `behindSecs` on `GET /v1/topology`. If you alert on that line, a roll no
  longer trips it.
- **A restarted member no longer answers `BeyondHorizon` to its first
  puller.** Each time a member came back, the first peer to pull from it
  logged `behind the peer's retention horizon; falling back to a snapshot`
  and transferred the whole store to learn one entry. The puller asked from
  its coverage of the member's origin — the member's previous write, from
  before the silence, collected long ago along with everything around it —
  and by a single horizon stamp that is beyond it. The puller now sends its
  vector with the request, and the member serves it when nothing it lacks
  has been collected, snapshot otherwise. On a large store this was the
  real cost of a routine restart.

Both fixes take full effect from the *second* roll onto this build: a
database an earlier build collected from has no per-origin record of what
was removed, so it is seeded with the old horizon and stays coarse below
it until each member has written and been collected once more. A member
running this build interoperates with one that does not, in either
direction, at the previous behaviour.
- **`count` no longer decodes every match into memory.** It took the length
  of a collected vector, which over a large collection — or a `__vectors`
  shadow, where every document is a vector with its text — cost the memory
  of the collection per request. It now counts as it goes and holds nothing.
- **An index-backed `find` no longer gathers every candidate key before
  reading the first document.** The range's keys were collected, sorted and
  deduplicated up front, so an unselective equality with `limit: 1` held the
  whole range and a `$in` union added a set on top. Candidates now stream out
  of one read transaction and are rechecked as they arrive: an equality on a
  complete key is one run already in `_id` order and stops where the page
  does; a `$in` is a merge of such runs; a range needing `_id` order keeps the
  `skip + limit` smallest keys of a pass. Results and their order are
  unchanged.
- **A sorted `find` no longer collects every match to sort it.** It keeps a
  heap of the `skip + limit` least under the sort, with `_id` ascending as
  the final key — the order a stable sort over an `_id`-ordered scan
  produced, so every page is the page it was.
- **The violations route no longer lists documents whose value has since
  been rewritten.** `GET …/violations` reported a recorded collision as long
  as every document it named still existed, so resolving one by rewriting a
  colliding value — the recipe the documentation gives alongside deletion —
  left it in the report until the oplog entry aged out. Each group is now
  re-evaluated when asked: a member deleted or rewritten so that its index
  keys no longer meet another member's leaves the group, a group with fewer
  than two members left is not reported, and an index that has been dropped
  or made non-unique no longer contributes any. Nothing is stored or written
  by the route; the change-stream event and the `/metrics` count are as
  before.
- **An update can no longer reach under `_id`.** The operators refused `_id`
  itself, but `{"$set": {"_id.x": 1}}` named a path *beneath* it, and setting
  a path beneath a scalar replaces the scalar with a document to make room —
  so `_id: 7` became `_id: {"x": 1}` and the document quietly left every index
  entry and oplog record that named it. `$set`, `$unset`, `$inc` and the rest
  now refuse any path under `_id` with the same `400` the bare name gets, and
  `$rename` refuses to rename onto one. Found by the fuzz harness on its first
  run over its own seeds (ADR-111).
- **A binary value's subtype survives the JSON boundary.** Responses always
  wrote it — `{"$binary": {"base64": …, "subType": "04"}}` for a UUID — but
  the request side ignored it and decoded every binary as generic, so a
  client that read a document and wrote it back changed the value without
  either side noticing. `subType` is now honoured on the way in: absent still
  means generic, and anything other than two hex digits is a malformed
  wrapper (`400`) like any other. Found by fuzzing (ADR-111).

## 0.16.4 - 2026-08-29

A patch: no wire, storage-format or API break; rolling upgrade. Four
additions that fell out of the embedding-model evaluation — two of them the
provider-generality gaps it exposed — and three fixes, one of which changes a
default: redb's page cache is bounded at 256 MiB now instead of 1 GiB, which
is where a node's resident memory was going.

### Added

- **`document_prefix` and `query_prefix` on a vector configuration.** Many
  embedding models are trained to see a task marker in the text — `passage:`
  / `query:` for E5 and BGE, `title: none | text:` for EmbeddingGemma, an
  instruction line for Nemotron and Qwen3 — and rank markedly worse without
  it: on the 2026-08-29 evaluation the two instruction-trained models called
  with bare text were the worst of eight (Nemotron-1B recall 0.40, e5-large
  unable to separate answers from nonsense). The worker now prepends
  `document_prefix` to every chunk it sends and the search path prepends
  `query_prefix` to `query` text; neither is stored or returned, and
  changing either reindexes like any configuration change.
- **`storage.cache_bytes`** bounds redb's page cache, which is most of a
  node's resident memory. It was redb's fixed 1 GiB default; it is 256 MiB
  now. The cache fills with reads and evicts only for room, never on a timer,
  so a node's RSS settles at its busiest period's level — three members
  measured at 460–590 MiB with every collection dropped — and this is the
  setting that decides where that level is.
- **`dimensions` on the `open_ai` provider.** Sent as the OpenAI request
  field of that name, so Matryoshka-trained models return a narrower
  vector than their native width; `dim` must equal it. Until now every model
  was stored at native width with no way to ask for less — and width is the
  real cost of a strong model (a 4096-wide one is four times the vector
  bytes of a 1024-wide one, and several times that on disk).
- **`DELETE /v1/db/{db}`** drops every collection in a database (`ddl` over
  the database; system databases refused).

### Fixed

- **An `open_ai` endpoint that already names the embeddings route is used as
  is.** The dialect appended `/v1/embeddings` to whatever `endpoint` said, so
  a provider that mounts the OpenAI-compatible API under a prefix —
  DeepInfra's documented `…/v1/openai/embeddings`, Azure's
  `…/openai/deployments/<name>/embeddings?api-version=…`, a gateway under a
  path — answered 404 on every call with no way round it. A setting ending in
  `/embeddings` (query string allowed) is now the full URL; a bare base still
  gets the standard suffix.
- **An emptied database no longer lingers in listings.** Creation was
  implicit in the first collection but removal was not implicit in the last,
  so a database whose collections had all been dropped stayed listed on every
  member forever. The last drop now removes it — decided inside the
  replicated drop, so peers converge without a database-drop entry of their
  own.
- **A collection missing on a clustered node says `retry: "elsewhere"`.**
  Created through a per-request load balancer, a collection lands on one
  member and reaches the others a sync round later; a request that arrived
  on another member in between got `404` with `retry: "no"`, which told the
  client that had just created it to give up. A node with peers now answers
  `elsewhere` (another member has it, this one will shortly); a node with no
  peers keeps `no`.

## 0.16.3 - 2026-08-28

A patch: one additive pair of `/metrics` series, nothing else.

### Added

- **`/metrics` reports what the embedding provider was asked and billed for.**
  `kimmy_embed_provider_requests_total` counts provider calls answered, and
  `kimmy_embed_provider_tokens_total` sums the input tokens the provider
  reported (`usage.prompt_tokens` for OpenAI-compatible APIs, Cohere's
  `billed_units.input_tokens`, Ollama's `prompt_eval_count`). Both count
  documents embedded by the worker and queries embedded for a search, so a
  delta across a load is the number a metered provider's invoice is made of
  — per node, per run, without the provider's dashboard.

## 0.16.2 - 2026-08-28

A patch: no wire, storage-format or API change; rolling upgrade. Two
cluster defects found the same day by driving bulk writes through a
per-request load balancer — one of them data loss — and one build change.
Operators of a multi-member cluster should take this one.

### Fixed

- **A replayed `DropCollection` no longer empties a recreated collection.**
  A collection recreated under the same name derives the same id, and peers
  re-deliver overlapping ranges as a matter of course — so a drop from the
  previous incarnation could arrive again after the recreation, resolve to
  the current collection, and delete its documents, indexes and vectors on
  that member, with replication lag still reading 0. Seen on a three-member
  cluster: one member left with 211 of 361 documents and every member
  missing vectors. A replicated drop is now applied only to the incarnation
  it was aimed at — ignored if it predates the create that produced the
  current one, or is at or before the drop that create followed. A
  replicated create now records the entry's own stamp as `created` rather
  than the applying node's clock, which is what makes that comparison safe.
- **Storage commits no longer stall the async runtime.** Every write
  transaction — the wait for redb's single writer lock and the fsync at
  commit — ran inline on a tokio worker thread. A few concurrent writers
  (bulk inserts spread across members through a load balancer, plus
  anti-entropy applying peers' batches, plus the embedding worker) pinned
  every worker: peers' TLS handshakes timed out after 5 s, `/metrics` hung
  for 10 s, SWIM marked the member down and back up, and per-collection
  ownership flapped with it. `Engine::begin_write` and the commit now yield
  the worker (`block_in_place` on a multi-thread runtime; no change off one),
  and `/metrics` gains `kimmy_runtime_stall_seconds` — the worst delay a
  250 ms timer on the runtime saw since the last scrape — so a blocked
  worker is a number before it is a handshake timeout.

### Removed

- **Intel Mac builds.** Releases no longer ship `x86_64-apple-darwin`
  binaries, and the Homebrew formula installs on Apple Silicon only. Linux
  x86_64 and aarch64 (static musl) and macOS aarch64 remain. It was the
  slowest build in every release for a platform no longer sold.

## 0.16.1 - 2026-08-28

A patch: no wire, storage or API change. Both fixes are in the embedding
worker and were found by loading 361 documents into a three-member cluster in
one batch. Rolling member-at-a-time is fine, and there is nothing to migrate.
One behaviour an operator may notice: a write made on a member that does not
own the collection now gets its vectors after one replication round instead
of immediately, because the owner embeds it rather than the writer.

### Fixed

- **Bulk ingest no longer embeds every document twice.** The node a client
  wrote to embedded each document immediately while the collection's
  rendezvous owner, whose deferral grace expired on everything the writer had
  not reached yet, embedded it all again — 570 provider calls for 361
  documents inserted in one batch. Ownership now decides on the streaming
  path too: the owner embeds every write it sees the moment its stream
  delivers it, and a non-owner embeds nothing on the stream, including its
  own writes. A non-owner's deferral is re-armed while the owner is alive and
  taken over only when ownership has moved, so an owner leaving mid-backlog
  is still covered (ADR-077, amended). A write made on a non-owner gets its
  vectors after one replication round instead of immediately.
- **The embedding provider reuses one HTTP client.** Every `embed` call built
  a new `reqwest::Client`, so each document cost a fresh DNS lookup and TCP +
  TLS handshake, and a drain of deferred documents issued those in a burst —
  seen on a three-member cluster as 31 `error sending request` failures in
  seven seconds against a provider that answered every sequential probe. The
  client is now built once per provider with connect (10 s) and request
  (60 s) timeouts, a 30 s pool idle limit and TCP keepalive; a transport
  failure is retried once inside the call before the worker's own 5 s retry.
- **Transport failures say what failed.** The error carries its kind —
  `connect`, `timeout`, `reset`, `other` — and the full cause chain rather
  than reqwest's outer message, and `/metrics` gains
  `kimmy_embed_provider_errors_total{kind}` alongside
  `kimmy_embed_failures_total`.

## 0.16.0 - 2026-08-28

The first release under Titus AI LLC and the first to declare a licence. A
minor rather than a patch for that reason — nothing technical changed: the
protocol, the storage format (schema 3) and the client APIs are those of
0.15.1, members of the two versions replicate to each other, and the upgrade
is an ordinary rolling one.

### Changed

- **Licensing.** KimmyDB is now developed by Titus AI LLC. The server
  (`kimmyd`, the crates it is built from, and the `kimmy` CLI) is licensed
  under the GNU AGPL-3.0; the client libraries (`kimmy-client`, `clients/go`,
  `clients/python`) are Apache-2.0; commercial licenses for the server are
  available from <licensing@titusai.io>. [LICENSING.md](LICENSING.md) has the
  plain-language version. Contributions now go through a [Contributor License
  Agreement](CLA.md), and security reports through [SECURITY.md](SECURITY.md).
- **`docs/handoff.md` is retired.** The running state-of-development note is
  no longer kept in the repository (#158).

## 0.15.1 - 2026-08-27

The first release of the 0.15 line that actually shipped. `v0.15.0` was
tagged, but its release build was cancelled before anything was published
— no GitHub release, no image — so everything listed under 0.15.0 below
arrives with this version. Operators upgrading from 0.14.0 should read the
0.15.0 notes: the replication wire format changed, and the upgrade is not a
rolling one.

### Changed

- **`DocRecord` no longer derives `Serialize`/`Deserialize`.** It was never
  on the wire or in a response — every use goes through the storage codec,
  which writes the body as raw bytes — and the derives were a trap: the
  first code to serialize one would have paid twelve bytes per byte, the
  defect 0.15.0 removed from `OplogEntry` and `SnapshotDoc`. Removing them
  makes that a compile error. No behaviour changes.

## 0.15.0 - 2026-08-27 (tagged, never published; see 0.15.1)

### Changed

- **A replicated document costs about its own size on the wire, not twelve
  times it** — **breaking, and not a rolling upgrade**. `OplogEntry.body` and
  `SnapshotDoc.body` are `Vec<u8>`, which serde encodes as a BSON *array of
  int32s*: one element, with its own index key, per byte. Every replicated
  document and every snapshot page was therefore inflated roughly twelvefold —
  a 1 MiB document became a 12.5 MiB entry, so a sync batch reached the 64 MiB
  frame limit at around 5 MiB of real data. Both fields are now `serde_bytes`,
  which encodes them as binary: measured at 12 520 922 bytes before and
  1 048 784 after for the same 1 MiB document, a **92% reduction** in
  replication and snapshot traffic.

  **Every node must be restarted together.** An un-upgraded peer reads binary
  where it expects an array and cannot decode the frame, so a mixed-version
  cluster does not replicate while the upgrade is in flight. Stop the cluster,
  upgrade it, start it again — the stored data is untouched, because storage
  has always written these bodies as raw bytes through its own codec, so
  nothing is migrated and nothing is at risk.

- **The MCP `list_databases` and `list_collections` tools omit KimmyDB's own
  internals** — the `__kimmy` system database and the `.__vectors` shadow
  collections — as `resources/list` has since ADR-027. A listing is an
  invitation, and an agent shown `notes.__vectors` next to `notes` opens a
  collection of float arrays that says nothing the source does not.
  `describe_collection` already reports whether a collection has vectors, and
  every tool still reaches an internal by name under the ordinary access
  check. The REST listing is unchanged (ADR-092).

## 0.14.0 - 2026-08-27

### Added

- **A `ddl` action, split out of `admin`, and it federates.** Creating and
  dropping collections, creating and dropping indexes, and configuring or
  disabling embeddings now require `ddl` rather than `admin`; `admin` still
  implies it, so no existing grant loses anything. `ddl` implies no data
  access and never reaches the system database. Unlike `admin` it maps freely
  through an identity provider — the case that forced it was an agent over
  MCP, federated through an OAuth server, told by the server's own
  instructions to `create_collection` before inserting and refused because
  the only action that allowed it was the one ADR-067 will not federate.
  The recommended agent role is `read`, `write`, `search`, `ddl` over the
  databases it owns (ADR-090).
- **Every write reports the stamp it produced.** `insert` already did;
  bulk insert now returns `stamps`, positionally parallel to `insertedIds`,
  and the filtered `update` and `delete` return `stamp` when they wrote
  exactly one document without `multi` — the version a conditional write
  (`if_stamp`, ADR-084) needs next. A multi write reports none, because one
  version cannot name several documents.

### Changed

- **Listing the collections of a database that does not exist is a 404.**
  It was `{"collections": []}`, byte-identical to a database in which the
  caller can read nothing and to an empty one, so a mistyped name looked like
  an empty result. A database that exists and hides everything from the
  caller still lists as `[]`: zero grants is not a refusal (ADR-066).
  Breaking for a client that treated the empty list as "no such database";
  it is why this is `0.14.0` rather than a patch.
- **The MCP instructions name the action each tool needs**, and the
  `hybrid_search` description says its scores are rank-fusion values that are
  not comparable with `vector_search` similarities — an agent carrying a
  similarity threshold across the two was dropping every hybrid result.

### Fixed

- **A deleted document could be returned by `vector_search` and
  `hybrid_search`.** Its chunks were removed by the embedding worker when it
  reached the `Delete` entry, not by the delete itself, so for a second or two
  on a healthy owner — and indefinitely if the worker was behind, disabled or
  another node's — the chunks were scored and returned with an `_id` that
  resolved to nothing. Both searches now check every hit against the source
  collection after ranking and drop the ones whose document is gone; a result
  can be shorter than `k` by the number of deletions the worker has not
  caught up with (ADR-091).
- **A `byo` collection's chunks were never removed when the document was
  deleted.** The "nothing to embed" bail sat above the delete branch in the
  worker, so client-supplied vectors stayed searchable until someone called
  the vectors `DELETE` route by hand.
- **An embed that finished after the document was deleted or replaced stored
  its chunks anyway.** The streaming path embedded from the oplog entry's
  image and wrote without re-reading the document; a slow provider call could
  land chunks after the `Delete` entry that should have removed them, with
  nothing left to remove them ever. The worker now re-reads the document's
  stamp after the provider returns and skips the write if it moved.

- **`openapi.yaml` says what a persistent `unknown` node status means.**
  `unknown` was described accurately but without the fact a failover-writing
  client needs: it is not `down`, and for a decommissioned node it is
  permanent until an operator deletes the registry document. Documentation
  only; no behaviour changed.
- **README states the data guarantees and the measured write speeds.** A
  "Data guarantees: ACID where, BASE where" section replaces the
  consistency-model list — per-request ACID on the accepting node, BASE
  across the cluster, the two durability classes, and the benchmark figures
  a reader needs before sizing a write workload — and the roadmap table now
  runs to M11. `compatibility.md` no longer claims that no `set_durability`
  call exists (false since ADR-088), and `benchmarks.md` no longer says the
  API offers no batching.

## 0.13.0 - 2026-08-27

### Removed

- **`kimmy login --client-credentials` and `kimmy token --client-credentials`**
  — **breaking**. The CLI is a tool for people; it no longer runs the OAuth2
  client_credentials grant, reads `KIMMY_OIDC_CLIENT_SECRET`, or uses a
  `client_secret` key in `~/.config/kimmydb/.kimmy`. A script or a service sets
  `KIMMY_TOKEN` (or the settings file's `token`) to a token minted elsewhere —
  with a self-hosted provider, a personal access token from its console,
  audienced at the node.
  A leftover `client_secret` line in the settings file is warned about and
  ignored rather than rejected, and `kimmy init` drops it on rewrite. Migration:
  replace `$(kimmy login --client-credentials)` with a personal access token
  (ADR-089).

### Fixed

- **`openapi.yaml` described `modified` wrongly.** The update response's
  `modified` counts documents *written*, which is every match, so it equals
  `matched`; the contract said it excluded unchanged documents. The other
  documents already said this correctly; the OpenAPI file — the one a client
  author is obliged to read — now agrees with them.

## 0.12.0 - 2026-08-27

### Added

- **`storage.durability`** — `durable` (every commit fsyncs before it
  returns; the default and unchanged behaviour) or `coalesced` (a commit is
  written without its own fsync and waits for the next shared one, one per
  `storage.commit_coalesce_ms` window, so N concurrent writers pay one fsync
  rather than N). Both are durable when the response returns; there is
  deliberately no class that is not. `GET /v1/version` reports the class as
  `durability`; `/metrics` gains `kimmy_fsyncs` and
  `kimmy_commits_grouped_total` (ADR-088).

- **`storage.multi_chunk_docs`** — how many documents a `multi: true` update
  or delete commits per transaction (default 1,000; 1 to 10,000). `update`
  and `delete` responses gain `commits`, the number of chunks the request
  landed (ADR-086).
- **`GET /v1/db/{db}/coll/{coll}/violations`** — the unique-index violations
  still standing on a collection: counts per index, or with `?index=<name>`
  the colliding groups with their documents. Derived from the retained
  oplog's `uniqueViolation` entries, keeping only those whose documents all
  still exist, so deleting one side resolves it. Authorised as `read`;
  `/metrics` keeps its name-free count (ADR-087).

### Changed

- **A `multi: true` update or delete commits in chunks** rather than one
  transaction, releasing the single writer between chunks, and the 10,000-
  match refusal that 0.11.0 introduced for `multi` is gone — any number of
  matches is allowed. Each chunk is still all or nothing; a failure in a
  later chunk leaves the earlier ones committed and answers with an error.
  `find_and_modify` keeps its 10,000-match ceiling, because it sorts the
  whole set before choosing.

## 0.11.0 - 2026-08-26

### Added

- **Conditional writes.** Every write now reports the version it produced
  (`stamp`, an opaque token), `find` returns versions on request
  (`"stamps": true`, a `stamps` array parallel to `documents`), and a read
  by id carries the document's version as its `ETag`. Every single-document
  write — `PUT`/`DELETE` by id (`?if_stamp=`), `update`, `delete` and
  `find_and_modify` (`if_stamp` in the body) — accepts a stamp and lands only
  if the document is still at that version; otherwise **`409 stale`**,
  `retry: no`, and nothing is written. A missing document is stale too,
  `upsert` or not. Check-then-act on one document, node-local, with no
  coordination (ADR-084). Advertised as the `conditional-writes` capability;
  `stale` joins the closed error-code set. The Rust, Python and Go clients
  gain the conditional variants and a typed `stale`, and the conformance
  suite holds all three to it.
- **A stale rejoiner is named.** A peer that comes back trailing this node
  by more than `storage.tombstone_retention_secs` may hold documents the
  cluster deleted and already collected the tombstones for, and merging it
  can resurrect them. The replication loop now logs one `WARN` the round it
  notices, and `GET /v1/topology` shows `staleSince` and `behindSecs` on that
  peer's entry until it is back within the window. Nothing is refused — the
  recommended action (reset the peer's data directory and let anti-entropy
  refill it) is the operator's call (ADR-085).
- **`chunk.max_tokens` on a collection's vector configuration.** `max_chars`
  assumes prose at about four characters per token; code, JSON and CJK run at
  one to two, so a chunk that fit the character budget could exceed the
  provider's input limit and be refused on every scan — seen live as a
  1073-token chunk cut at 2000 characters. When set, a chunk is also cut once
  its estimated token count (one token per two bytes of UTF-8, conservative
  for every common script) reaches `max_tokens`. Absent keeps the character
  rule alone. The permanent-failure `WARN` in the embedding worker now names
  the database, collection and `_id` of the document it skipped.

### Fixed

- **`update` and `delete` by filter no longer lose concurrent writes.** The
  operators ran on an image collected in a read transaction and the result
  was stored in a separate write transaction, so two concurrent `$inc`s on
  one document could both read the same value and one increment was lost —
  on a single node, against the documented per-document atomicity. Four
  writers × 500 increments left the counter at 500. Both routes now match
  and write inside one write transaction, through the same engine body
  `find_and_modify` has always used (ADR-083).
- **`find_and_modify` with a filter on `_id` no longer scans the
  collection** under the writer; it looks the document up directly, as
  `find` and `update` already did.

### Changed

- **`storage.tombstone_retention_secs` shorter than `storage.oplog_retention_secs`
  is refused at startup.** It was the one retention setting under which a
  partition shorter than the oplog window could resurrect deleted documents:
  a peer replays the delete's oplog entry after the tombstone it needs to
  lose against has been collected. Anyone who set retention backwards must
  raise tombstone retention to at least the oplog window; the defaults (24 h
  both) pass unchanged (ADR-085).
- **A `multi: true` update or delete is one transaction.** All of it lands or
  none of it does, and it costs one fsync rather than one per document. The
  writer is held for the whole request, so the request is **refused above
  10,000 matches** — the same ceiling and error as `find_and_modify` —
  where it previously ran to completion one document at a time. Narrow the
  filter or add an index; a request that failed part-way used to leave the
  earlier documents written and now leaves none.

## 0.10.2 - 2026-08-26

### Fixed

- **`kimmy_embed_documents_total`, `kimmy_embed_chunks_total` and
  `kimmy_embed_failures_total` now count the streaming path.** The common
  case on an owner — a document this node wrote, embedded from its own oplog
  entry — was never counted: since 0.5.0 those three series moved only for
  deferred re-checks and scans, so a healthy owner read zero while its
  vectors demonstrably landed, and a provider outage on the live path was
  invisible to the one signature (`failures` climbing while
  `documents_embedded` does not) the counters were added for. Seen on the
  production cluster, where an owner's `documents_embedded` read 1 from a rescan
  and never moved as inserts were embedded within seconds. Failures are
  counted per attempt, retries included, on both paths.

## 0.10.1 - 2026-08-26

### Fixed

- **The embedding worker stopped for good when its position had been
  collected.** The worker resumes from a recorded oplog position, and
  retention collects the oplog: a member down or partitioned for longer than
  `oplog_retention_secs` came back to a position the oplog no longer held,
  `watch` refused it, and the worker returned the error — one `embedding
  worker stopped` warning, then a node with **no embedding worker at all**
  until the next restart hit the same position and stopped again. A stream
  invalidated mid-run ended the worker the same way. Seen on a production
  cluster after a member spent ten hours unable to sync: it came back owning
  a collection and embedded nothing from then on. The worker now recovers:
  it opens a fresh stream from the oldest retained entry, then rescans every
  owned, server-embedded collection for stale or missing vectors, and keeps
  running. Embedding is idempotent, so the overlap costs storage reads, not
  provider calls. The scan's completion line now reads `scanned a
  collection's vectors` with a `reason` field (`a configuration change` or
  `a lost stream position`).

## 0.10.0 - 2026-08-26

### Fixed

- **A snapshot could not carry half of all collections.** The snapshot page
  and cursor named collections by a bare `u64`, and BSON has no unsigned
  64-bit integer, so any collection whose derived id sits above `i64::MAX`
  made the page unencodable: the serving member logged `cannot fit into
  BSON` and closed the connection, and the member asking — one beyond its
  peers' oplog retention horizon, the only case a snapshot serves — never
  caught up. The same defect was fixed for oplog entries in ADR-031; the
  snapshot types kept the raw integer, and the in-process snapshot tests
  never serialised a page. Both fields are now `CollectionId`, which
  encodes as reinterpreted signed bits. Found on a production cluster, where
  every pair went dark 24 h after birth once retention passed the pinned
  floors described below.

- **Anti-entropy could loop on the same window forever.** A member whose
  newest own stamp is one it never ships — a unique-violation record — left
  every peer's resume point pinned below it, and once a full batch of other
  members' entries lay between the two, each sync round re-served that batch
  unchanged: `applied=0, superseded=1021` every five seconds, and
  `kimmy_replication_lag_seconds` reading the cluster's age rather than any
  backlog. A full batch now advances the witnessed vector to the end of the
  window it delivered, for every origin the peer advertised, so each round
  consumes a window and the round that reaches the tail clears the rest
  (ADR-082). Data replication was unaffected — writes still arrived through
  the other peer — so upgrading changes what the gauge and the sync log say,
  not what the members hold. The storage-level `merged a batch from a peer`
  debug line now carries `ddl` and `unknown_collection`, matching the peer
  summary above it.

### Changed

- **Quieter auth flow.** `kimmy init` lost its preamble and closing hints —
  what remains is the question, the discovered answers, and where the file
  landed (the machine-readable line on stdout is unchanged). The device flow
  no longer narrates "Opened." after the fact: silence is confirmation, and a
  browser that failed to open still says so.

## 0.9.0 - 2026-08-26

### Added

- **Every command uses the federated token cache.** After `kimmy login`,
  `kimmy whoami`, `databases`, queries — all of it — just works until the
  token nears expiry: commands with no explicit token fall back to the cache
  login and `kimmy token` write, keyed by issuer, client and resource.
- **The device flow offers to open the browser for you.** Print URL, press
  Enter, default browser opens on the verification page (code pre-filled via
  `verification_uri_complete` when the provider sends one). Skipped entirely
  when stdin or stdout is not a terminal.

### Changed

- **`kimmy login` caches its token by design** (ADR-080): the opt-in from
  ADR-075 lasted exactly as long as nobody read the cache — which was until
  data commands started doing so today, and the documented workflow failed
  with a misleading 401. `--cache-token` is removed along with the opt-in.
- The post-401 hint says `run \`kimmy login\`` first now, instead of pointing
  at flags when the common case has none to set.

### Fixed

- **A recreated collection can no longer inherit its predecessor's documents
  through a stamp tie** (ADR-081). Collections derive their id from `(db,
  name)`, so drop-and-recreate yields the same id, and the only guard against
  a pre-drop document flowing back was a *strict* tombstone comparison — which
  ties when the peer's last write and the drop share a millisecond, as two
  engines on one machine routinely do. Recreations now record the drop's stamp
  as an **incarnation floor** and suppress replicated entries at or below it.
  Collections created without a drop behind them carry no floor and behave
  exactly as before. Surfaced as an intermittent CI failure; the window was
  reachable in production wherever a peer's final pre-drop write tied with the
  millisecond of the drop.

## 0.8.0 - 2026-08-26

### Added

- **`kimmy init` discovers instead of interrogating.** It now asks for one
  thing — the node URL — and reads the RFC 8707 resource identifier and the
  issuer from the node itself, the same document `kimmy login` already
  consumes. The client id shows its registered default (`kimmy-cli`) and Enter
  keeps it; explicit prompts return only for nodes too old to publish
  metadata. Re-runs carry existing secret keys forward rather than dropping
  them, secrets are never read interactively, and the output says what was
  written and what was deliberately left to flags and environment.

### Changed

- **Re-running `kimmy init` no longer panics — and neither does anything
  else.** With a settings file present, every subcommand without OIDC flags
  (`databases`, `ping`, `whoami`, …) aborted with `` "issuer" is not an id of
  an argument`` before doing any work: the dotfile loader asked clap for value
  sources that exist only on `login`/`token`. Those commands now skip the
  provider settings entirely.

## 0.7.0 - 2026-08-26

### Added

- **`kimmy init` and a settings file: `~/.config/kimmydb/.kimmy`.** Init
  prompts once per setting — the current value shown as the default, Enter
  keeps it — then writes the file `0600`; running it again re-prompts and
  overwrites. The file is dotenv-style and covers url, token, password,
  issuer, client_id, client_secret, resource, scope, cache_token. Precedence
  per setting is **flag > environment variable > file**, so it fills gaps and
  never overrides something already said. Unknown keys and broken lines are
  errors naming the line.
- **`kimmy roles …` and `kimmy users …`.** The administrative surface the
  federation round made necessary: stored roles (ADR-073) — the things OIDC
  role mappings point at — can now be created, inspected, granted against and
  revoked from the CLI (`roles grant/revoke` are live edits; they apply on the
  callers' next request), and local accounts can be created, granted,
  disabled and deleted without curl. Disable is new server-side too:
  `POST /v1/users/{name}/disabled` ends every session the account holds and
  refuses new logins while keeping the record — the reversible form of
  deletion, guarded like deletion is (not your own account, not the last
  enabled user).

### Changed

- **Bare `kimmy` shows the help screen** — the same long help `--help`
  prints, on stdout, exit 0. Previously it was a two-line usage error telling
  the user to run again with a flag.
- **The system database never matches a wildcard (ADR-079).** A grant of
  `{db:"*"}` no longer reaches `__kimmy` — whose `__users` collection holds
  password hashes and token versions. Wildcard-granted callers stop seeing it
  in listings and are refused on direct access; two doors remain, holding the
  `admin` action anywhere (root and every admin deployment are untouched) or a
  grant naming `__kimmy` exactly, down to its collection pattern. Anyone who
  was deliberately reading system collections through a wildcard must write
  that exact grant now.

## 0.6.0 - 2026-08-25

### Added

- **`kimmy whoami`.** How the node sees the caller: principal name, local or
  federated, and the grants that identity holds — the one-command answer to
  "I logged in fine, why does everything refuse?"
- **A zero-grant note on empty listings.** `kimmy databases` and
  `kimmy collections` filter through authorization server-side, so an identity
  whose token carries no grants sees what an empty cluster looks like. When a
  listing comes back empty and `/v1/auth/whoami` confirms the caller holds no
  grants at all, the CLI says so on stderr; stdout is unchanged.
- **`KIMMY_OIDC_ROLE_MAPPINGS`: role mappings through an environment
  variable.** A container deployment that configures the node with env vars
  could federate but had no way to say what a federated identity was worth —
  `role_mappings` was TOML-only, so such nodes ran with zero mappings and
  every federated caller held zero grants (empty listings, bare 403s). The
  variable takes one JSON array of mapping objects and **replaces** the file's
  list when set; every startup refusal applies unchanged (ADR-078).
- **`kimmy token`.** Prints the caller's access token again: the cached one
  while it stays fresh, otherwise one federated flow whose result is kept, so
  `$(kimmy token)` costs nothing after the first call until the token nears
  expiry. Caching is implied — invoking the command *is* the asking ADR-075
  requires — and what is stored does not change: access token only, `0600`,
  never a refresh token. Federated flows only; `kimmy login <user>` remains
  how local accounts print a token.

### Changed

- **`kimmy login` federates by default.** With no arguments it runs the device
  flow against the node's identity provider; naming a user (`kimmy login ada`)
  logs into that local account as before. Previously bare `kimmy login`
  refused with "name the user to log in as", so nothing scripted depended on
  the old behaviour — but the flag spellings all still work, including
  `--oidc`, which now only spells the default out.

## 0.5.0 - 2026-08-25

### Added

- **Embedding work is owned per collection.** Backfill scans and deferred
  re-checks run on the node the collection's rendezvous hash assigns — the
  same function webhooks and TTL expiry use — instead of on every member.
  Closes the 3x provider-call amplification measured under replication lag
  (ADR-077).
- **The embedding worker can be turned off per node**: `[vector]
  worker_enabled = false` or the one-way `--disable-vector-worker` flag /
  `KIMMY_DISABLE_VECTOR_WORKER`. A disabled node consumes replicated vectors;
  vector search is unaffected.
- **Embedding observability**: `kimmy_embed_documents_total`,
  `kimmy_embed_chunks_total`, `kimmy_embed_deferred_total`,
  `kimmy_embed_skipped_not_owned_total` and `kimmy_embed_failures_total` on
  `/metrics`.

### Changed

- `/metrics` gained five series; scrapers asserting an exact series set need
  the additions.

## 0.4.0 - 2026-08-24

### Added

- **Roles are first-class stored objects.** A role is one named set of grants
  that several principals point at, managed at `/v1/roles` and assigned with
  `POST /v1/users/{name}/roles`. Both halves of the system can now reach the
  same definition: a local user names a role on its record, and an
  `[[auth.oidc.role_mappings]]` entry can name one with `role = "analyst"`
  instead of repeating its grants inline. Requires `admin` over `*`, the same
  bar as managing users.

  **Role grants are added to a principal's direct grants, never a replacement** —
  effective permission is the union of the two, so a user holding no roles is
  completely unaffected. No storage migration and no on-disk schema bump: roles
  live in an ordinary system collection created on demand, and user records
  written before this decode as holding no roles. See ADR-073.

- **`auth.oidc.allow_federated_admin`**, default `false`. With it off — the
  behaviour that shipped in 0.2.0 — a federated principal can never hold
  `admin`. It exists because that absolute refusal makes a large deployment
  impossible rather than awkward: auditors flag the privileged local accounts
  outside the IdP that the rule requires. Turning it on is announced in the
  startup summary every time. See ADR-074.

### Changed

- **Editing or deleting a role revokes the live tokens of every local user
  holding it**, and the response reports how many accounts that was. Without it
  a *narrowing* edit would take effect only as each token expired. Federated
  principals need no such revocation and are not counted: their grants resolve
  from the role store on every request, so an edit reaches them on their next
  call. Their role *membership* is a different matter — it is frozen in the
  provider's access token until that token expires.

- **The audit record carries the roles a principal held.** The roles held, not
  "the role that decided": grants are a union and more than one role can supply
  the same permission. It matters most for a federated caller, where there is no
  local record to recover the association from afterwards.

- **A role mapping naming neither `role` nor `grants` now stops the node at
  startup.** It could never have granted anything, so it was a typo — and the
  failure it produced instead was a caller who authenticated and was then
  authorized for nothing, with no indication that the configuration was at
  fault.

## 0.3.0 - 2026-08-23

### Added

- **KimmyDB names itself as an OAuth 2.0 protected resource.** When
  `auth.oidc.audience` is written as an `https` URL, a node publishes RFC 9728
  metadata at `/.well-known/oauth-protected-resource` naming that identifier
  and its authorization server. `kimmy login --oidc --url <node>` now needs
  nothing else configured — it reads both values off the node — and a
  conformant MCP client can discover where to authenticate the same way.
- **`kimmy login` sends an RFC 8707 `resource` parameter**, on the device flow
  and the client-credentials flow, via `--resource` / `KIMMY_OIDC_RESOURCE` or
  the node's own metadata. Without it the only audience the CLI could obtain
  was whatever the provider defaulted to, so an audience naming this node
  specifically was unreachable from the tool.
- **`WWW-Authenticate` on every 401 and 403** (RFC 6750 §3), pointing at the
  metadata document when there is one. A request that offered no credentials is
  told how to authenticate and deliberately carries no `error` code; a bad
  token gets `invalid_token`, and a denied request `insufficient_scope`.
  `POST /v1/auth/login` is exempt — it is where a token comes from, not a
  bearer-protected resource.
- `kimmyd check-config` and the startup log now say whether the node publishes
  protected resource metadata, and why not when it does not.
- **`auth.oidc.require_at_jwt`** (`KIMMY_OIDC_REQUIRE_AT_JWT`), default `false`:
  refuse a federated token whose `typ` header is not `at+jwt` (RFC 9068 §4).
  Off by default because providers disagree about stamping it — Entra ID sends
  `typ: JWT` on v2 access tokens — so a strict default would refuse every token
  from a supported provider. Turn it on when yours is known to emit it. If
  `auth.oidc.audience` is an `https` URL you are already covered without it: an
  ID token's audience is a client id and can never be a resource identifier.
- **`kimmy login --cache-token`** (or `KIMMY_TOKEN_CACHE`) reuses the access
  token from a previous login instead of authenticating again. **Off unless
  asked for**, so nothing changes for anyone who does not pass it. The token
  goes in a `0600` file under `$XDG_CACHE_HOME/kimmy` (or `~/.cache/kimmy`),
  keyed by issuer, client and resource, and is reused until it is within a
  minute of expiring. **A refresh token is never requested and never stored**,
  with or without the flag. See [ADR-075](docs/decisions.md).

### Changed

- **`auth.oidc.audience` written as `http://` is now refused at startup**, as
  is one carrying a fragment. Every other audience is accepted exactly as
  before, including opaque strings, Entra ID's `api://<guid>` and `urn:`
  values — those simply publish no metadata. No existing configuration that
  used `https` or an opaque string needs editing. See
  [ADR-071](docs/decisions.md).
- **`kimmy login --client-credentials` now authenticates with HTTP Basic** when
  the provider advertises `client_secret_basic`, falling back to the request
  body only when it advertises the body and not Basic. RFC 6749 §2.3.1 makes
  Basic mandatory for an authorization server and the body optional, so this is
  the method that is always available. The id and secret are form-encoded
  before the header is built, as §2.3.1 requires — which matters whenever a
  secret contains a `:`, a `+`, a space or a non-ASCII character.
- **`kimmy login --client-credentials` no longer requests any scope by
  default.** `--scope` previously defaulted to `openid profile` for both flows,
  but there is no end user in the client-credentials grant, so `openid` asks
  for an ID token that cannot be issued — some providers ignore it, others
  refuse the request. The device flow still defaults to `openid profile`, and
  an explicit `--scope` still wins for either. **If you relied on the old
  default for a service account, pass `--scope` explicitly.**
- **Documentation only, no behaviour change:** [Security](docs/security.md) now
  states where authorization stops and why. The collection is the finest unit
  of protection — no document- or field-level security, no ABAC, no embedded
  policy engine — and **named roles will not change that ceiling** when they
  arrive. It also explains that a trailing `*` on a grant's `db` matches a
  prefix, so `sales*` covers `salesforce` and any database created later with
  that prefix, and records why `/metrics` keeps its unauthenticated place on
  the main listener rather than gaining a second port. See
  [ADR-076](docs/decisions.md).

### Fixed

- **`/mcp` now answers a rejected request with `WWW-Authenticate`, and its
  traffic reaches `/metrics` and tracing.** It was merged onto the router
  *after* the layer that counts, times, traces and adds the challenge, and a
  router merged after a layer keeps its own empty middleware stack — so every
  MCP request skipped all four. The header is the half that matters: an MCP
  client holding no credentials has no other way to discover its authorization
  server, which is the case RFC 9728 exists to serve, so a bare 401 left it
  needing to be configured by hand. Nothing about MCP authorization itself
  changed — a request without a valid token was refused before and is refused
  now — and REST routes were never affected.

### Security

- **`kimmyd check-config` no longer prints `auth.jwt_secret` or
  `auth.root_password`.** It dumped the whole configuration, and those two
  fields with it, to a terminal — and to CI output, and to anything pasted into
  a bug report. `jwt_secret` signs every local token the cluster issues, so
  reading it is enough to mint any principal, `root` included. Both now
  serialize as `<redacted>`, and the documented workflow was the one that leaked:
  the config file keeps both commented out in favour of `KIMMY_JWT_SECRET` and
  `KIMMY_ROOT_PASSWORD`, exactly so the secret lives only in the environment.
  Whether each is *set* is still shown, which is the question `check-config`
  exists to answer. **Rotate `auth.jwt_secret` if its value has been through a
  shared log or a pasted report**; rotating it invalidates every local token in
  issue, which is the intended effect.
- **A federated token's `nbf` is now validated.** `jsonwebtoken` leaves that
  check off by default, so a token stamped as not valid until a future time was
  accepted before it was due (RFC 7519 §4.1.5). The same 60-second leeway `exp`
  gets applies, and a token carrying no `nbf` is unaffected — the claim stays
  optional.
- **A provider's discovery document must now name the issuer it was fetched
  for**, and the `jwks_uri` it names must be `https` (OpenID Connect Discovery
  §4.3, RFC 8414 §3.3). Checked in both places that read one: the node's key
  refresher and `kimmy login`. Without it, anything able to answer for the
  well-known path chose which signing keys a node trusts — or, on the CLI,
  where a client secret is sent. Plain `http` to a loopback address stays
  allowed, so a locally-run provider still works. **An operator whose provider
  publishes an issuer that differs from the configured one — a trailing slash
  is the usual case — will now see a startup failure naming both values.** See
  [ADR-072](docs/decisions.md).

## 0.2.0 - 2026-08-23

### Added

- **Distributed tracing and OTLP metrics.** A node can now export spans and
  counters to an OpenTelemetry collector. Configure it under `[telemetry]` (or
  `KIMMY_OTLP_ENDPOINT`); there is no enable flag, because setting an endpoint
  is what turns it on. Spans cover the HTTP request, the executor operation —
  so REST and MCP produce the same ones — the storage commit that is the fsync,
  anti-entropy rounds, the embedding worker, webhook deliveries and the OIDC
  key refresh. Inbound `traceparent` is honoured and outbound webhook
  deliveries carry one. See [docs/operations.md](docs/operations.md) and
  ADR-068 through ADR-070.
- `--otlp-endpoint`, `--otlp-protocol`, `--otlp-sample-ratio`,
  `--otlp-service-name` and `--telemetry-include-names`, each with a `KIMMY_*`
  environment variable.
- The process counters behind `/metrics` are also reported over OTLP, as
  observable instruments reading the same atomics — bridged, not duplicated, so
  the two surfaces cannot disagree (ADR-070). **`/metrics` itself is
  unchanged**, and is now pinned by a golden test over the whole render plus an
  ordered series-name assertion over the route's body.
- **Enterprise OIDC federation.** A node can now accept tokens from one
  external OpenID Connect provider alongside its own local users. Configure it
  under `[auth.oidc]` (or `KIMMY_OIDC_ISSUER` / `KIMMY_OIDC_AUDIENCE` /
  `KIMMY_OIDC_ROLES_CLAIM`), map claim values to grants with
  `[[auth.oidc.role_mappings]]`, and every route, MCP tool and audit record
  works for a federated caller exactly as it does for a local one.
  RS256/ES256 against the provider's JWKS, with issuer, audience and expiry
  validation and 60 seconds of clock-skew allowance. See
  [docs/security.md](docs/security.md) and ADR-064.
- `kimmy login --oidc` — RFC 8628 device authorization, the flow `gh auth
  login` uses. The code and URL go to stderr and the bare token to stdout, so
  `export KIMMY_TOKEN=$(kimmy login --oidc)` works as it always has. Nothing
  is written to disk, and no refresh token is ever requested or kept.
- `kimmy login --client-credentials` — for a service account. The client
  secret comes from `KIMMY_OIDC_CLIENT_SECRET`; there is deliberately no flag
  for it, for the same reason there is no `--password`.
- `Builder::token_provider` on the Rust client: an async callback that supplies
  a fresh token at connect time, before expiry, and once after a 401. This is
  how a long-lived application plugs in its own OIDC refresh — the client
  library deliberately does not implement OAuth2.
- `kimmy_jwks_refresh_total{outcome}` on `/metrics`. Worth an alert: a node
  that has stopped reaching its provider keeps verifying perfectly until the
  provider rotates its keys, and then refuses every federated caller at once.
- `kimmyd check-config` now performs a live discovery and JWKS fetch when
  `[auth.oidc]` is configured, and fails if the provider cannot be reached.

### Security

- **Telemetry omits names by default.** With `telemetry.include_names = false`
  — the default — a span is named for its route template
  (`/v1/db/{db}/coll/{coll}/docs`) or its operation (`find`, `insert`), neither
  of which is built from anything you stored. Turning it on adds
  `db.namespace`, `db.collection.name` and `url.path`, which publishes your
  schema to whatever holds the traces. **Only spans are exported, never log
  events**, and audit records never reach a collector at any setting. See
  [docs/security.md](docs/security.md) and ADR-068.
- **OTLP over HTTP only, never gRPC**, and `https://` collector endpoints are
  refused at startup rather than failing silently at every export. This keeps
  the build free of a second native dependency stack, so the musl and arm64
  cross-compiles are unchanged (ADR-069). A collector reachable only over gRPC
  or TLS needs an OpenTelemetry Collector in front of it.
- **`admin` cannot be granted through an IdP claim.** A role mapping naming the
  `admin` action stops the node at startup. Administration stays reachable only
  through a local account, so a misconfigured or compromised identity provider
  cannot mint a superuser over the database (ADR-067).
- Federation is refused in combination with `--insecure-no-auth`, where the
  role mappings would enforce nothing while appearing to.
- A non-`https` `auth.oidc.issuer` is refused: the signing keys are fetched
  from that URL, and over plaintext they can be substituted.

### Changed

- `GET /v1/auth/whoami` gained a `federated` boolean. A name cannot answer the
  question — an identity provider is free to assert a subject matching a local
  account — and a federated principal has no local record, so it cannot change
  a password or be revoked from here.
- Audit records carry `federated` alongside `unauthenticated`, so the three
  origins of a principal stay distinguishable in the log.
- The `kimmy` CLI's 401 hint is now issuer-aware: with `KIMMY_OIDC_ISSUER` set
  it points at `kimmy login --oidc` rather than at a local password login the
  caller may not have.
- `POST /v1/auth/refresh` refuses a federated principal with a 400 explaining
  that the identity provider renews that token. Previously it would have
  failed with a misleading "this token is no longer valid".
- The container image is tagged `latest` only for a final release. Previously
  a prerelease tag would have taken over `:latest` if prerelease publishing
  were ever enabled.

### Notes for operators

- **Federated sessions cannot be revoked from KimmyDB.** There is no local
  record to carry a token version, so the session ends when the provider's
  token expires. Keep federated token lifetimes short (ADR-065).
- Role mappings are configuration: changing one is an edit and a restart, and
  in a cluster a rolling one (ADR-066).
- Startup does **not** wait for the identity provider. A briefly unreachable
  provider must not stop a database from restarting, so the key fetch retries
  in the background and local users keep working meanwhile.

## 0.1.0 - 2026-08-23

The first tagged release. Everything below already works and is exercised by
tests and by driving real nodes — see the status table in
[docs/README.md](docs/README.md).

### Added

- JSON document storage on redb: multi-database, Mongo-style queries
  (17 filter operators), update operators, sort, projection, cursor paging,
  and an aggregation pipeline with a hard memory ceiling.
- Change streams over WebSocket on a single node — resumable by token, no
  replica set required.
- Leaderless clustering: SWIM membership over UDP, oplog anti-entropy over
  TCP, DNS/Kubernetes discovery, snapshot resync.
- Secondary indexes: compound, descending, multikey, unique (single-node),
  TTL and partial.
- Vector search and automatic embeddings: per-collection providers, HNSW
  above 500 vectors, hybrid search fused by reciprocal rank fusion.
- An MCP server inside the database at `/mcp`, sharing authorization with
  REST.
- Authentication and RBAC: Argon2id, JWT with sliding refresh, per-collection
  grants, login rate limiting, audit log.
- TLS termination for HTTP/WebSocket/MCP, with hot certificate reload.
- Webhooks with signed deliveries and cluster failover.
- Online backup, offline restore, and point-in-time rewind.
- The `kimmy` CLI, first-party Rust/Python/Go clients, and a conformance
  suite that drives all three against a real server.
- Build identity baked into every artifact: `kimmyd` logs version and commit
  at startup, `kimmy --version` and `GET /v1/version` report the same values,
  and a tarball build without `.git` still compiles (commit `unknown`).
- Release engineering: tag-driven releases via cargo-dist — static musl
  Linux binaries (x86_64, arm64), macOS binaries (x86_64, arm64), SHA256
  checksums, a Homebrew formula for `kimmy`, and a multi-arch container
  image at `ghcr.io/titusai-io/kimmydb`.
