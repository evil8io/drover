# api-filter

This file is the reference of the api-filter: the request sequences, the flags, the log fields, and the metrics. The short document for users is `docs/api-filter.md`.

The api-filter is a filter in front of Rancher. It lets a tenant list the namespaces of its projects with kubectl, k9s, and other Kubernetes clients. The list contains only those namespaces. With `--fanout` on, the api-filter also lists and watches a namespaced kind across those namespaces, cluster-wide, in one call.

Rancher grants a project member `get` on the namespaces of its projects, but it does not grant `list`. A `kubectl get ns` request through a Rancher kubeconfig gets a 403 error, but `kubectl get ns <name>` works. This service is an HTTP reverse proxy in front of Rancher. A Gateway or an Ingress routes the paths in Requirements to the service, and it routes every other path to Rancher directly.

## How it works

The service handles two request patterns from a Rancher kubeconfig. With `--fanout` on, it also handles the requests in Fan-out. It passes every other request to Rancher unchanged.

**List namespaces**

1. The service sends the request to Rancher with the caller's own credentials.
2. When Rancher answers with a status other than 403, the service returns that answer to the client unchanged.
3. On a 403 error, the service reads the allowed namespaces of the caller. These namespaces are the allowed set of the caller. For a caller with a Rancher token or a session cookie, the service gets them from Steve, the Rancher API server in the cluster agent. For a caller with a ServiceAccount token, the service gets them from the RBAC rules of the caller. See the paragraphs after this list.
4. For a plain list, the service makes a new request with the service token, without a cookie, and with a label selector. The service token is the API token of the Rancher service user (see Requirements). The selector matches `field.cattle.io/projectId` on the complete projects of the caller in these conditions:
   - Every allowed namespace is in a complete project.
   - No namespace of another project has the label of a complete project.

   In every other case, the selector matches the allowed namespace names. When the caller cannot see a namespace, this name selector does not match a namespace.

   The project of a namespace is the project in its `field.cattle.io/projectId` annotation, which has the form `<cluster>:<project>`. A project member can change the label of its namespace, so the service does not decide the project by the label alone. An allowed namespace is in a project only when its `field.cattle.io/projectId` label has the same project as its annotation. The event filter of item 6 applies the same rule.

   A complete project is a visible project of the caller in which every namespace is an allowed namespace. To find these projects, the service lists the namespaces under the label of each visible project that contains an allowed namespace, with the service token. The service takes the project of each listed namespace from its annotation. The project thus stays complete when a namespace of another project has the label of that project. When a page of that list is above a limit of Fetch size, the caller does not get a complete project. The fetch does not fail.
5. For a watch (`?watch=true`), the service makes a new request with the service token, without a cookie, and with the caller's own query. The service gives the watch a project selector or a selector that does not match a namespace, or it does not give the watch a selector. A project selector matches a new namespace of a project automatically. A name selector needs a new upstream watch for each new namespace. The service merges the selector of the caller into that selector, as it does on a list. These three cases apply:
   - A caller without a namespace and without a project gets the selector that does not match a namespace.
   - A caller whose namespaces are all in its complete projects gets a `field.cattle.io/projectId` selector on those projects. A new namespace of such a project matches that selector automatically.
   - A caller with a namespace outside its complete projects does not get a selector. A single label selector cannot match that namespace and the projects of the caller at the same time.

   The service keeps every Accept entry of the caller with the media type `application/json` in the new request, for example a table request from kubectl. It drops every other entry, for example protobuf or CBOR. When no entry remains, the service sets `application/json`.
6. The service sends the new request to Rancher, and it streams the answer to the client. The event filter runs on every watch, also on a watch with a selector. The event filter passes an event when every namespace in the event is in the allowed set. It also passes an event when the project of the namespace, as item 4 gives it, is a complete project of the caller. The event filter drops every other `ADDED`, `MODIFIED`, or `DELETED` event. The fetch of the allowed set can get a 429 error of the shared fetch rate limit or of the fetch slots. The event filter then uses the last allowed set of the stream. That set is the set of the last fetch of the event filter, or of the last re-read of the stream. The event filter uses it for at most two cache TTLs after its fetch. After a 401 or a 403 error of the fetch, that last set is empty. On a 429 error of the fetch rate limit per caller, the event filter drops the event. The reason is that the caller can keep its own limit empty.

   The event filter checks a `BOOKMARK` event with a name in the same way. It passes a `BOOKMARK` event without a name. It passes an `ERROR` event only when the object of the event is a `Status`. It drops an event of another type, and a value that is not a watch event.

   A server-side table event has one row per namespace, and the event filter checks the name and the labels of each row. For a watch without a selector, the event filter is the only check. For a watch with a selector, the event filter is a second check after the selector.

   The event filter reads each event with a read buffer of 4 KiB. It does not decode the labels or the annotations into memory. It keeps the bytes of an event only while the event can pass. It decides at the name of the namespace or at the end of its metadata. For an event that is larger than 32 KiB before that decision, the service takes an event slot of the merged watches, see Merged watch. Without a free slot, the stream waits for one. The service frees the slot when it drops the event, or when the client takes the event. A client that does not take such an event within 30 s loses its stream.

A request is a watch when its `watch` parameter is present with a value other than `0` or `false`. The API server reads the parameter in the same way. The answer to a watch request is a stream over chunked HTTP, or over a websocket connection after a protocol switch. When Rancher grants a namespace to the caller after the start of the watch, the namespace becomes visible in one of three ways:

- A project selector matches the new namespace at once, when the project is a complete project of the caller.
- A watch without a selector also gets the event, when the cached allowed set contains the namespace at the time of the event.
- In the other cases, the service itself changes the stream, as described below.

The cache of allowed sets has one entry per cluster and per credential that Rancher reads. The credential is the token in the first `Authorization` value. For the scheme `Bearer`, the token is the text after the scheme. For the scheme `Basic`, the token is the URL base64 decoding of that text. The scheme can be in any case. More than one space can follow the scheme. When the first `Authorization` value is blank or absent, the credential is the first `R_SESS` cookie.

All these forms of one token are the same credential, and thus have one cache entry. A second `Authorization` value, a second `R_SESS` cookie, and any other cookie are not part of the cache key.

The service keeps a 401 or a 403 error of the fetch in the cache for one cache TTL, as it keeps an allowed set. The service completes a fetch that started, also when the client closes its connection. The service keeps the answer of that fetch in the cache. A fetch ends after 30 s, or earlier at a deadline that the service sets for the read. An example of such a deadline is the budget of the deciding re-read of a merged watch.

To fetch the allowed set, the service reads from Steve, from the project list, or from the rules review. When one of these reads gets a 401 or 403 error, the caller gets the native 403 error of its own request, with its message. The native 403 error is the answer of Rancher to the original request of the caller. A client that gets a 401 error for a valid token authenticates again. The native answer contains the name of the permission that the caller does not have. The service returns a 429 error of a fetch rate limit to the caller unchanged.

A ServiceAccount token is a bearer JWT whose subject starts with `system:serviceaccount:`. Rancher 2.9.0 and later accepts such a token on `/k8s/clusters/<id>/` when the `ClusterProxyConfig` object of the cluster has `enabled: true`. Rancher verifies the token against the cluster and keeps the identity of the caller, so the RBAC of that cluster controls the access. Such a caller is not a Rancher user. It does not have a project.

The service therefore reads the allowed namespaces of such a caller from a `SelfSubjectRulesReview`. It creates the review with the credentials of the caller, in the namespace `drover:cluster-rules`. A namespace cannot have a name with a colon, so the review contains only the rules of the ClusterRoleBindings of the caller. The allowed set does not contain a namespace from a RoleBinding. The rules of a Role apply in the namespace of the Role only. When a Role contains the name of another namespace, the caller still cannot get that namespace.

The built-in `system:basic-user` role grants every authenticated caller the permission to create that review. The allowed set is the union of the `resourceNames` of the rules that grant `get` on `namespaces` in the core group. A wildcard in the verbs, the groups, or the resources also matches. This allowed set does not have a project. A list thus gets a name selector. A watch gets only the event filter, without a selector.

With a rule that grants `get` on `namespaces` without names, the tenants are not separated. A caller without such a rule does not have an allowed namespace. In both cases, the caller gets the native 403 error of its own request, with its message, and not an empty list.

To see the rules that the service reads, run `kubectl auth can-i --list` with the token of the ServiceAccount. Run the command in a namespace where the ServiceAccount does not have a RoleBinding.

The stream of a namespace watch stays open when the allowed set of the caller changes. Headlamp does not open a new watch after a clean end of a stream. After such an end, Headlamp does not update its view until the user reloads the view.

The service re-reads the allowed set of the caller once per cache TTL, on a timer. The service reads the set from the cache of a plain list, so the service makes at most one more fetch per cache TTL for the re-reads. When the re-read gets a 429 error or another error, the service keeps the stream as it is until the next re-read. A 429 error is the exception when the last allowed set of the stream is older than two cache TTLs. The service then ends the stream, as described below. The event filter then does not have an allowed set that it can use, and it drops each event. When the re-read gets a 401 error, the credential of the caller is not valid, for example because the token is deleted or expired. The service then ends the stream with a clean end, without an event. The next request of the client gets the 401 error of Rancher. After every other re-read, the service compares the new names with the names of the stream. It then builds the selector again from the new set:

1. For each name that the caller loses, the service sends a `DELETED` event with the object `{"kind":"Namespace","apiVersion":"v1","metadata":{"name":"<name>"}}`, before any other change. The caller listed that name before, so the event does not contain new information for the caller. The event can come after the `DELETED` event of the upstream watch. A client accepts that second event without a problem. The service also sends this event in place of an upstream event that the event filter dropped.
2. A watch that does not take an event of the service ends instead, as described in the list below. For such a watch with a project selector, the service first reads each lost namespace once with the service token. The upstream watch sends the `DELETED` event of a deleted namespace. It also sends that event for a namespace whose `field.cattle.io/projectId` label no longer matches the selector. The service therefore keeps the stream open when the read gets a 404 answer. It also keeps the stream open when the `field.cattle.io/projectId` label of the namespace does not match the selector.

   The service counts a read with another status as a namespace under the selector. The service then ends the stream, so that the client does not keep a stale namespace. The service stops the reads at the first name for which it ends the stream.
3. A watch with a selector gets a new upstream watch when the selector changes. The new request has the new selector, but it does not have a `resourceVersion`, `resourceVersionMatch`, or `sendInitialEvents`. The API server starts such a watch with an `ADDED` event for each namespace under the selector. The client thus gets the namespaces that the caller gains. A client treats the `ADDED` event of a namespace that it already has as an update. The service then closes the old upstream watch.
4. A new upstream watch takes one token of the fetch rate limit per caller. The caller decides when its allowed set changes. Each new upstream watch replays the namespaces under the selector for every open stream of that caller.
5. A watch without a selector keeps its upstream watch, because a new upstream watch without a selector replays every namespace of the cluster. For each name that the caller gains, the service reads that namespace with the service token. The stream then gets an `ADDED` event with the object of the answer. The allowed set of the caller contains that name, so the caller is allowed to read it. When the read gets a status other than 200, the service tries again at the next re-read.

A new namespace in a complete project of the caller does not change the selector. The service then keeps the upstream watch, and the upstream watch sends the event of that namespace. A chunked stream gets an event of the service as one line. An upgraded stream, a stream over a websocket connection, gets it as one text frame with plain JSON. On a websocket connection, the service does the handshake of the new upstream watch itself, with a new key.

The service ends the stream after an `ERROR` event in the cases below. The event has a Status of code 410 and reason `Expired`. The client then lists again before it watches again.

- The Accept header of the client contains an `as` parameter, for example `as=Table` for a server-side table. In addition, the caller loses a name, or the watch does not have a selector and the caller gains a name. Under item 2, the service keeps the stream open for a lost name whose `DELETED` event the upstream watch sent. The objects of such a stream have a form other than a namespace. A table event also needs the columns of the stream. The service therefore does not write an event of its own on that stream.
- The query of the client contains a `labelSelector` or a `fieldSelector`, in the same cases. The service does not apply that selector to an event of its own.
- The allowed set of a watch with a selector changes, and the new set needs a watch without a selector.
- The request for the new upstream watch gets a status other than 200, or other than 101 on a websocket connection.
- An event of a namespace of the caller is larger than 3 MiB. The event filter does not keep the start of such an event when the event passes only through a complete project. The reason is that the filter knows the decision only at the project annotation. This applies to a new namespace whose name is not in the allowed set yet.
- The caller does not have a free token for the new upstream watch.
- The last allowed set of the stream is older than two cache TTLs. The re-read then gets a 429 error of the fetch rate limit per caller or of the fetch slots.

An upgraded stream gets a websocket close frame with status 1000 after the `ERROR` event, so the client reports a normal closure. A stream also ends in these cases:

- The service drains at shutdown.
- The re-read of the allowed set gets a 401 error. An upgraded stream then gets the close frame, without an `ERROR` event.
- The upstream watch ends.
- The client closes the connection.

On a websocket connection, the service gets the watch stream as RFC 6455 frames. The API server sends one event per text frame, as plain JSON, under every subprotocol, also under `base64.binary.k8s.io`. A proxy between the API server and the service can split the stream into messages at other points, or send base64 text. A message then contains a part of an event, several events, or the end of one event and the start of the next. The service therefore decides the form of each message separately. A message whose first byte after white space is `{` is plain JSON, and under `base64.binary.k8s.io` only, every other message is base64 text.

The service reads the payload of a text or a binary message, with its continuation frames, as a stream of bytes. It decodes a base64 message on the way with `base64.StdEncoding`. The event filter of the chunked path reads that stream, with the same memory limits. A message thus does not have a size limit. The service does not end the stream for an event of a namespace that the caller cannot see, also above 1 MiB. It writes each event that passes as a new message of its own, with a newline after the event. That message has the opcode of the upstream message that contains the end of the event. It is base64 text only when that upstream message is base64 text.

The service forwards a close, a ping, and a pong frame unchanged, also while a message is incomplete.

The service does not offer a websocket extension in the upgrade, because it does not read a compressed payload. The service deletes `Sec-WebSocket-Extensions` from the privileged request, the request with the service token. When the 101 answer still contains an extension, the service ends the stream at once with a close frame. It counts that stream in `drover.filter.watches.rejected`.

The service also ends the stream with a close frame when it cannot decode a message. It does the same for a value of the stream that is not JSON. In both cases, the position in the stream is lost. The service writes a `warn` line.

**Review access**

The service reads the body of a `selfsubjectaccessreviews` request. It intercepts a review of a list or a watch on the namespaces resource. A review can contain a namespace, because kubectl sends the namespace of the kubeconfig context, also for this cluster-scoped resource. The service ignores that attribute. With `--fanout` on, the service also intercepts a review of a cluster-wide list or watch of another resource. The service sends an intercepted review to Rancher with the caller's own credentials.

A review request, with its body and its answer, must complete within 10 s. The service applies this limit to the review path only. At the limit, the service also cancels a request that is still open, for example an `exec` that waits for its protocol switch.

When Rancher denies an intercepted review, the service sets `allowed: true` in the answer, but only when the caller has at least one allowed namespace. The service passes every other review through unchanged. It reads a JSON review or a Kubernetes protobuf review, and it answers an intercepted review in JSON. The answer of Rancher contains a copy of the spec of the review. The service grants a review only when that copy is still for that list or that watch. The parser of the service ignores the case of JSON keys, but the parser of the API server does not.

## Fan-out

With `--fanout` on, the service answers a cluster-wide list of a namespaced kind, for example `kubectl get pods -A`, with one request per allowed namespace. It merges the answers into one collection.

1. A Rancher project member has the list permission inside the namespaces of its projects only. It does not have the list permission at cluster scope. A cluster-wide list then gets a 403 error from Rancher.
2. The service sends the native request first. The fan-out starts only after that request gets a 403 error.
3. The service sends each namespaced request of the fan-out with the credentials of the caller, not with the service token. RBAC checks each request separately. The caller thus does not get a permission beyond the permissions that it already has.
4. When the request for a namespace gets a status other than 200, the service leaves that namespace out of the merge. The service stops the fan-out at a 404 error, because the kind then does not have a namespace scope. The caller then gets the native 403 error. For a cluster-scoped kind, for example `nodes`, the caller also gets the native 403 error. The service returns it after this 404 error, or after the discovery check of item 5.
5. A caller that cannot see an object of the kind gets an empty collection, not the native 403 error. This applies to a caller without an allowed namespace. It also applies to a caller for which RBAC denies the list in every allowed namespace. A client then shows an empty view instead of an error, as it does for the namespace list.

   When the service does not get a collection from any namespace, the caller gets the empty collection only when the upstream answers 403 for every namespace. Otherwise, the caller gets the native 403 error. In this case, the service also writes a `warn` line with the count of failed namespaces. An example is a 502 error for a namespace during an outage, or a 429 error.

   With an empty collection, a client shows the outage as an empty view. An informer empties its store. An informer retries after an error.

   The service reads the kind and the scope of the resource from the discovery document of the api path, with the credentials of the caller. The service needs discovery here, because the merge does not have an answer to take the kind and the scope from. For a cluster-scoped kind, the caller still gets the 403 error. The caller also gets the 403 error for a resource that is not in the discovery document.
6. The service streams the merged answer to the client. The service keeps the elements of at most `--fanout-concurrency` answers in memory at the same time. For a tenant with hundreds of namespaces, the service then does not need more than that count of answers in memory.

   The service limits the count of namespaced requests of all fan-outs together to `--fanout-max-inflight`. A caller thus cannot multiply the load on Rancher beyond that count. Each request takes one slot of that limit, and it keeps the slot until the client reads its answer. The requests of one caller take at most `--fanout-max-inflight-per-caller` slots. Without that limit per caller, the clients of one caller that do not read their answers any more can keep every slot. The fan-outs of every other caller then wait.
7. The service puts the `kind`, the `apiVersion`, and the `metadata` fields after the elements in the merged answer. The `resourceVersion` of the merge is the lowest value of the answers, so the service has that value only after the last answer. The API server serializes the keys of an unstructured object in alphabetical order. The `kind` of a custom resource list is thus also after its elements upstream. A JSON object does not have a fixed field order, so this position is valid. The service asks discovery for the kind when the answers do not contain one.
8. The merged answer does not contain a `continue` token. The service also drops the `limit` and the `continue` parameters of the caller. A `continue` token is valid for one namespace only. A client that reads a merged answer reads one page, and it stops there.
9. The service merges a `List` and a `Table` in the same way. In a merged `Table`, the service keeps the `columnDefinitions` field of the first answer. kubectl then shows the table view with its columns.

When a caller has more allowed namespaces than `--fanout-max-namespaces`, a cluster-wide list of that caller gets a 403 error. The service then does not run a fan-out.

On the `selfsubjectaccessreviews` path, the service grants a cluster-wide `list` and a cluster-wide `watch` of any named resource. It does this when `--fanout` is on and the caller has at least one allowed namespace. A review of the resource `*` or of the group `*` gets its native answer. RBAC still checks the real permission on the list and on the watch. When the caller does not have a real permission for a granted list or watch, the caller gets an empty answer, not an error.

**Merged watch**

With `--fanout` on, the service also answers a cluster-wide watch, for example `kubectl get pods -A --watch`, with one upstream watch per allowed namespace. It merges the upstream watches into one stream.

1. The service opens the upstream watches at the same time, on the namespaced path of the kind, with the credentials of the caller. `--fanout-max-watch-namespaces` is the maximum size of that set of watches. A caller with more allowed namespaces than that maximum gets a 403 error, and the service does not open an upstream watch.

   By default, that maximum is lower than `--fanout-max-namespaces`. For a list, one upstream request is open for the length of that request. For a watch, one upstream connection stays open until the stream ends. Each client of the caller has its own set of connections.

   Each open takes one slot of `--fanout-max-inflight` and of `--fanout-max-inflight-per-caller`. Each new try of item 7 also takes a slot.
2. At the start of the stream, the service keeps the query of the caller on each upstream watch, with its `resourceVersion` and its `timeoutSeconds`. The merged list has the lowest `resourceVersion` of its answers, so a watch from that value loses no event. When the list answer of a namespace had a higher revision, the upstream watch of that namespace repeats the events between the two revisions. A client treats a repeated event as an update of an object that it already has.
3. When the upstream watch of a namespace gets a status other than 200, the service leaves that namespace out of the stream. The new tries of that watch are in item 7. For a 404 error, the caller gets the native 403 error, because the kind then does not have a namespace scope. The service reads the kind and the scope from the discovery document, as on the list path. For a cluster-scoped kind, or for a resource that is not in the discovery document, the caller gets the native 403 error.

   Rancher can create the role bindings of a namespace after the start of the stream. The service then opens the watch of that namespace at a new try of item 7. When the service does not open any upstream watch for another reason, the caller gets the native answer. A client retries after an error. An example of such a reason is a 502 error.

   A caller with the `list` right and without the `watch` right in every allowed namespace also gets an open stream without an event. Such a caller has a stale view, as it has for such a namespace in a stream with other namespaces.
4. A caller that cannot see a namespace gets an open stream without an event. On the list path, such a caller gets a collection without an element. At the `timeoutSeconds` of the caller, the service ends a stream that started without an upstream watch, with a clean end. The API server ends a watch in the same way. Without that parameter, the service ends such a stream after 1800 s, the default minimum request timeout of the API server. A client that watches again after the end gets new tries of each namespace.
5. The service does not send a `BOOKMARK` event on the merged stream, and it drops `allowWatchBookmarks` from the upstream requests. A bookmark contains the revision of one namespace. A client that resumes the merge from that bookmark loses the events of every other namespace. A watch-list, a watch with `sendInitialEvents=true`, is the exception. For a watch-list, the service keeps `allowWatchBookmarks` on each upstream watch, and the client gets the initial events of each upstream watch.

   After the service gets a `BOOKMARK` on every upstream watch, it sends one `BOOKMARK` on the merged stream. That `BOOKMARK` has the annotation `k8s.io/initial-events-end` and the lowest `resourceVersion` of the upstream bookmarks. A caller without an upstream watch at the start of the stream gets that `BOOKMARK` at once. That `BOOKMARK` has an empty `resourceVersion`. It contains the kind from the discovery document.
6. The service re-reads the allowed set of the caller once per cache TTL, on a timer. The service reads the set from the cache of a plain list, so the service makes at most one more fetch per cache TTL for the re-reads.

   An upstream watch goes on with the events of its namespace after the caller loses that namespace. The service therefore ends the stream when the re-reads of two ticks in a row fail, as in item 8. The second of these re-reads gets a full cache TTL. A re-read that is still open after that time counts as a failed re-read. One failed re-read does not end the stream. Examples of a failed re-read are a 429 error of a fetch rate limit and a Steve outage. The service opens the watch of a gained namespace outside the timer, so a wait for an in-flight slot does not delay a re-read.

   The client can thus get the events of a lost namespace for at most the sum of three times. The first time is the age of the cached set at the last successful re-read, up to 1 cache TTL. The second time is 2 cache TTLs of failed re-reads. The third time is 1 cache TTL for the last re-read. With the default cache TTL of 15 s, this time is 60 s. An event write that is in progress at the end adds up to one write limit of item 9. Without a failed re-read, the time is at most 2 cache TTLs plus the time of one fetch.
7. The service adds a namespace that the caller gains to the open stream. The upstream watch of that namespace does not have a `resourceVersion`. The client therefore gets an `ADDED` event for each object that exists in that namespace. After these events, the client gets the live events of that namespace. The service also drops `resourceVersionMatch`, `sendInitialEvents`, and `allowWatchBookmarks` from that request.

   When the watch of a namespace does not open, the service tries again at the next re-reads. The service makes at most 3 tries per namespace and per stream. This limit applies to a namespace at the start of the stream and to a gained namespace alike. The service tries again because Rancher creates the role bindings of a new namespace some seconds after the namespace. With this limit, the cost of a namespace that the caller cannot watch is at most 3 requests per stream.
8. When the caller loses a namespace, the service ends the stream. Otherwise, the client keeps the objects of that namespace. The service also ends the stream when the caller gains a namespace and the allowed set goes above `--fanout-max-watch-namespaces`. The next watch of the client then gets the 403 error of item 1. The service also ends the stream when the re-reads of two ticks in a row fail, as in item 6. It ends the stream when a gained namespace is above the connection limits of item 9. It ends the stream when an upstream event is above 3 MiB, as in item 9. A client that watches again from its last `resourceVersion` would get that event again. Before the service ends the stream in each of these cases, it sends an `ERROR` event with a Status of code 410 and reason `Expired`. A client with an informer treats that event as the end of its `resourceVersion` window, and it lists again before it watches again.
9. When one upstream watch ends, the service ends the merged stream. Otherwise, the client gets stale data for that namespace, and it does not get a report about the problem. The service does not send an `ERROR` event before this end. The namespaces of the stream do not change, and a new watch from the last `resourceVersion` includes all of them.

   The service reads an event of an upstream watch into memory only with an event slot. It returns the slot when the write of that event to the client ends. One caller holds at most 2 event slots, and all callers together hold at most 8. One merged watch holds at most one slot at a time. An upstream watch waits for the first byte of its next event without a slot. While it waits for a slot, the rest of the event stays on its connection, so the upstream sends more slowly. The service returns the in-flight slot of an upstream watch when the upstream answers, so `--fanout-max-inflight-per-caller` does not bound these events.

   The event data of all merged watches in memory is at most 8 slots × (2 copies × 3 MiB + 64 KiB), about 49 MiB. For one caller, it is at most 2 × (2 × 3 MiB + 64 KiB), about 12 MiB. The two copies are the blocks in which the service reads the event, and the one buffer into which it joins them. The 64 KiB is the spare part of the last block. Each upstream watch also holds a read buffer of 512 bytes. An upstream event above 3 MiB ends the stream, as in item 8.

   Each upstream watch connection also costs memory without an event. This memory is the buffers and the goroutines of the transport and of the merge, and the receive buffer of the socket in the kernel. An upstream watch that waits for an event slot leaves the rest of its event in that receive buffer. The socket of an upstream watch therefore has a receive buffer of 16 KiB, which Linux doubles for its own accounting. The upstream watches of merged watches and of namespace watches use these sockets. A list and a fetch use sockets with the default buffer, so they keep their throughput. The service counts the upstream watch connections of all merged watches against `--fanout-max-watch-connections` and `--fanout-max-watch-connections-per-caller`. A merged watch that needs more connections than the service or the caller has left gets a 429 error. The error has a `Retry-After` of 10 s, in the header and in the `retryAfterSeconds` details of the Status. client-go watches again after a 429 without a new list (`isWatchErrorRetriable` in `tools/cache/reflector.go` of client-go v0.37.2). After the 503 of the watch limits, it lists again. A list of a cluster-wide kind costs one request per namespace of the caller. A gained namespace above these limits ends the stream, as in item 8. The budget is 64 KiB per connection, so the connections take at most 1024 × 64 KiB = 64 MiB with the defaults. The memory of the merged watches is thus at most the event data plus the connections, about 49 MiB + 64 MiB. etcd refuses a request above 1.5 MiB by default. The JSON of a stored object can be larger than its stored form.

   The service also ends the stream when the client does not take an event within 30 s. Without this end, a client that does not read keeps its event slots until the upstream watches end. The other merged watches of the caller then wait. The service drops the event that the client did not take. It ends the stream with an error, not with a clean end, and without an `ERROR` event. The time limit applies to each write, so a stream without events stays open.

   While a merged watch waits for an event slot of the service, the service ends each event write that is in progress for 3 s or more. It checks every 0.75 s. Without this shorter limit, a few callers whose clients do not read hold all event slots. Each event of every other caller then waits up to 30 s for a slot. A client must thus take each event within 30 s, and within 3 s while all event slots of the service are in use. When the clients of other callers hold all event slots, a correct caller waits at most about 3.75 s for a slot.

   The memory bound has these costs:

   - Callers at the connection limit per caller can keep all connections of the service. With the defaults, 4 callers with 5 merged watches of 50 namespaces each take 1000 of the 1024 connections. A new merged watch of another caller then gets the 429 error until a connection is returned. An operator with a larger memory limit raises `--fanout-max-watch-connections` and `--fanout-max-watch-connections-per-caller`, see Memory budget.
   - While another merge waits for an event slot, a client must take each event within 3 s. The client thus needs a read rate of at least the event size divided by 3 s, for example 1 MiB/s for an event of 3 MiB. The limit is fixed. It does not depend on the progress of the write. With a limit on progress only, a caller that reads slowly on purpose keeps an event slot for minutes.
   - A ConfigMap below its data limit of 1 MiB can be above the event limit of 3 MiB as JSON. The JSON encoder of the API server writes `<`, `>`, `&`, and most control characters as 6 bytes each. Each update of such an object ends the merged watches that include its namespace with the 410 error. The data of a Secret is base64 text in JSON, so a Secret does not have this problem.

   The JSON encoder is `json.NewEncoder` of Go with its default HTML escaping, in `pkg/runtime/serializer/json/json.go` of apimachinery v0.37.2. The ConfigMap page of the Kubernetes documentation has this text: "The data stored in a ConfigMap cannot exceed 1 MiB."
10. On this path, the service controls the transport to the client, because it does not relay a single upstream stream. A chunked client gets the events as a newline-delimited JSON stream. A client that asks for a websocket gets the protocol switch from the service itself.

    Such a client gets one text frame with plain JSON per event under every subprotocol, as the API server sends it. In the 101 answer, the service names the first subprotocol of the offer that is `binary.k8s.io` or `base64.binary.k8s.io`. When the client sends a close frame, the service ends the stream. The service answers a ping frame with a pong. A watch client does not send data, so the service reads the payload of a data frame of the client in small parts and discards it. The service ends the stream on a frame of the client above 1 MiB. It ends the stream on a control frame above the 125 bytes of payload that RFC 6455 permits. It ends the stream on a frame header that is not valid, for example a 64-bit length with the top bit set. It ends the stream before it reads the payload of such a frame.
11. The service uses the chunked transport for every upstream watch. The service deletes the handshake headers of the caller from the upstream request.

## Requirements

1. A Rancher service user with `get`, `list`, and `watch` on `namespaces` in every cluster whose tenants use the service. A `cluster-owner` binding also grants these permissions.
2. An API token of that service user. The token does not have a scope.
3. The token in a Secret that is mounted into the service.
4. Route rules on the Rancher hostname for these requests:

   | Match | Method | Path | Target |
   | --- | --- | --- | --- |
   | `Exact` | GET | `/k8s/clusters/<id>/api/v1/namespaces` | the service |
   | `PathPrefix` | GET | `/k8s/clusters/<id>/api/v1/namespaces` | Rancher |
   | `PathPrefix` | GET | `/k8s/clusters/<id>/api/v1` | the service |
   | `PathPrefix` | GET | `/k8s/clusters/<id>/apis` | the service |
   | `Exact` | POST | `/k8s/clusters/<id>/apis/authorization.k8s.io/v1/selfsubjectaccessreviews` | the service |

   A Gateway selects the rule by the specificity of the match, not by the order of the rules. An `Exact` match has precedence over a `PathPrefix` match. A longer prefix has precedence over a shorter prefix. The rule with the namespaces prefix therefore matches every namespaced read. The Gateway thus sends `exec`, `attach`, `portforward`, and a log stream to Rancher, and not to the service. Give the Rancher rule the same unlimited request timeout as the service rule, because those streams stay open for minutes.
5. For a ServiceAccount caller, JWT authentication on the cluster. This authentication needs a `ClusterProxyConfig` object with `enabled: true`, in Rancher 2.9.0 and later. A ClusterRoleBinding of the caller binds a role with a rule that grants `get` on `namespaces`. The namespaces of the caller are in the `resourceNames` of that rule.

With these routes, the service becomes the data path for most reads of a tenant. The tenant then depends on the availability and the latency of the service for those reads.

## Configuration

Run `drover api-filter [flags]` to start the service.

| Flag | Default | Meaning |
| --- | --- | --- |
| `--listen` | `:8080` | The address that the service listens on. |
| `--upstream` | (required) | The URL of Rancher. Use `http://` or `https://`. The path must be empty or `/`. |
| `--upstream-ca-file` | | The PEM bundle that the service uses to verify an `https` upstream. |
| `--upstream-insecure-skip-verify` | `false` | When the flag is on, the service does not verify the certificate of an `https` upstream. |
| `--token-file` | (required) | The file with the API token of the Rancher service user. |
| `--cache-ttl` | `15s` | The lifetime of a cached allowed set. |
| `--max-cache-entries` | `1000` | The hard limit on the count of cached allowed sets. |
| `--fetch-rate` | `50` | The shared rate limit for the fetch of an allowed set, in fetches per second. The burst is twice the rate. |
| `--fetch-rate-per-caller` | `5` | The rate limit of one caller for the fetch of an allowed set, in fetches per second. The burst is twice the rate. |
| `--fanout` | `false` | When the flag is on, the service answers a cluster-wide list of a namespaced kind with one request per allowed namespace. |
| `--fanout-max-namespaces` | `200` | The count of allowed namespaces above which the service answers a cluster-wide list of a namespaced kind with a 403 error. |
| `--fanout-concurrency` | `16` | The count of namespaced requests of one fan-out that run at the same time. The service also uses this count to limit the memory of one fan-out. |
| `--fanout-max-inflight` | `64` | The count of namespaced requests of all fan-outs that run at the same time. This count also includes the opens of the upstream watches of all merged watches. |
| `--fanout-max-inflight-per-caller` | `16` | The part of `--fanout-max-inflight` that the requests of one caller take at the same time. |
| `--fanout-max-watch-connections` | `1024` | The service answers a new cluster-wide watch with a 429 error and a `Retry-After` of 10 s when the merged watches have more upstream watch connections than this count. Each connection takes about 64 KiB of memory. |
| `--fanout-max-watch-connections-per-caller` | `256` | The merged watches of one caller take at most this part of `--fanout-max-watch-connections`. |
| `--fanout-max-watch-namespaces` | `50` | The count of allowed namespaces above which the service answers a cluster-wide watch with a 403 error. |
| `--max-watches` | `1000` | The count of open watch streams above which the service answers a new watch with a 503 error. |
| `--max-watches-per-caller` | `100` | The count of open watch streams of one caller above which the service answers a new watch of that caller with a 503 error. |
| `--log-level` | `info` | The log level. The value is one of `debug`, `info`, `warn`, or `error`. |
| `--shutdown-grace` | `20s` | The grace period for the shutdown after SIGTERM or SIGINT. |
| `--otlp-endpoint` | `$OTEL_EXPORTER_OTLP_ENDPOINT` | The OTLP gRPC endpoint, as `host:port` or as a URL. When the value is empty, telemetry is off. |
| `--otlp-traces` | `true` | When the flag is on, the service sends traces to the OTLP endpoint. |
| `--otlp-metrics` | `true` | When the flag is on, the service sends metrics to the OTLP endpoint. |
| `--service-name` | `$OTEL_SERVICE_NAME`, or `drover` | The `service.name` resource attribute. With an empty value, `--service-name=`, the service does not set a `service.name`, so that a collector can derive it. The SDK still takes a `service.name` from `OTEL_SERVICE_NAME` or `OTEL_RESOURCE_ATTRIBUTES`. |

`--upstream-insecure-skip-verify` is for an upstream inside the cluster with a certificate from a private CA. Use the flag when the deployment of the service does not have a copy of that CA. Then limit the path to Rancher with a network policy.

The service counts each watch against `--max-watches` and `--max-watches-per-caller` from before its upstream request until its stream ends. A burst of parallel watches then cannot go above a limit. With the per-caller limit, one caller cannot take every stream of the service. A merged watch has one upstream connection per allowed namespace. One caller then has at most `--max-watches-per-caller` times `--fanout-max-watch-namespaces` upstream watch connections. With the defaults, this maximum is 5,000 connections.

The service closes the connection of the client 5 s after the end of a websocket stream, unless the client closes it first. This applies to a merged watch and to a namespace watch. When the service ends a stream itself, for example at a drain or after a failed new upstream watch, it also closes the upstream watch at once. It does not wait for the next frame of that upstream. The service closes a websocket stream that it passes through unchanged in the same way, after its upstream ends the stream. An example is the namespace watch of an admin. A stream whose upstream is still open, for example an exec, keeps its connection.

A chunked watch stream of a client that does not read has the same problem. After the end of the stream, the reverse proxy waits in its write to that client. The send buffer of the connection stays in the memory of the service. 5 s after the end of a chunked watch stream, the service therefore sets a write deadline on the connection when the write still waits. The server then closes the connection. At the end of a stream, the reverse proxy half-closes the connection, and it then waits until the client closes it. The watch limits do not count the connection after the end of its stream. Without the close, a client can keep connections and their goroutines outside the watch limits.

For `--max-watches-per-caller` and `--fanout-max-inflight-per-caller`, a caller is one Rancher user, the user in the SelfSubjectReview of the caller. A user with more than one token is one caller. A ServiceAccount is one caller per cluster, by the subject in the payload of its token. The service does not verify that subject (see Logging). When the service cannot read the user, a caller is one credential.

For `--fetch-rate-per-caller`, a caller is one credential until the first fetch of an allowed set with that credential. The service reads the user in that fetch. After that fetch, a caller is that user, as for the two flags above. A ServiceAccount is the subject in the payload of its token from the first fetch on, also when the rules of the caller do not contain a namespace. When the user does not have a limit yet, the limit of the credential becomes the limit of the user. The tokens that the first fetch took stay taken. The service keeps at most 10,000 of these binds of a credential to its user, about 2.2 MiB. Above that count, the service deletes the bind with the oldest use. The next fetch of that credential then gets a limit of its own again.

The upstream is the Rancher Service inside the cluster, for example `http://rancher.cattle-system.svc`. The public hostname is not a valid upstream, because the Gateway or the Ingress routes the filtered paths on that hostname back to the service.

The service also starts without a token file. Until the token file contains a token, the service returns a 502 Status on a filtered request.

The service always answers `GET /healthz` with status 200 and body `ok`. It answers `GET /readyz` with status 200 and body `ok` in normal operation. After the shutdown starts, it answers `GET /readyz` with status 503 and body `draining`.

### Memory budget

The memory limit of the pod, the connection limits of the merged watches, the watch limit, and the event slots belong together. The memory of the service is at most the sum of these parts:

| Part | Formula | With the defaults |
| --- | --- | --- |
| Upstream connections of the merged watches | `--fanout-max-watch-connections` × 64 KiB | 1024 × 64 KiB = 64 MiB |
| Event slots | 8 slots × (2 × 3 MiB + 64 KiB) | about 49 MiB |
| Namespace watches | `--max-watches` × (4 KiB + 32 KiB + 32 KiB) | 1000 × 68 KiB, about 66 MiB |
| Fetch slots | 4 fetches × 2 × 2 MiB | 16 MiB |
| Base | The binary, the caches, and the goroutines of the open streams | |

The 64 KiB of a connection includes its socket receive buffer of 16 KiB, which Linux doubles. A namespace watch holds a read buffer of 4 KiB, at most 32 KiB of an event without an event slot, and the same socket receive buffer. A fetch holds the buffer of its decoder and one string of at most 2 MiB. For one caller, the parts are `--fanout-max-watch-connections-per-caller` × 64 KiB, 2 event slots, `--max-watches-per-caller` × 68 KiB, and 2 fetch slots. With the defaults, that sum is about 16 MiB + 12 MiB + 7 MiB + 8 MiB = 44 MiB.

The service sets the soft memory limit of the Go runtime to 60 percent of the memory limit of the pod. The soft limit does not count the socket buffers in the kernel, so 40 percent stays for them.

Raise `--fanout-max-watch-connections`, `--fanout-max-watch-connections-per-caller`, and `--max-watches` only together with the memory limit of the pod. With the defaults, one caller at every limit stays below a memory limit of 256Mi. Several callers that each use every path at its limit at the same time can still go above a memory limit of 256Mi. The send buffers of the client connections are not in the sum, because the kernel sizes them.

A correct deployment sees the connection limit first. With the default of 1024 connections per replica, a replica admits about 100 merged watches of 10 namespaces each. A merged watch above that limit gets the 429 error with a `Retry-After` of 10 s, and the client watches again later.

## Behaviour differences

| Difference | Detail |
| --- | --- |
| Cache delay | A role change becomes visible after the delay of Rancher plus the cache TTL. On an open watch, the delay of the service can reach two cache TTLs, because at a re-read, the service can read a cached set that is one TTL old. The shared fetch rate limit or the fetch slots can have no free token. The event filter of an open namespace watch then uses the last allowed set, for at most two cache TTLs. The delay is then longer. |
| Field selector | The answer to a field selector on a name outside the allowed set is an empty list. The answer to a `get` on that name is Forbidden. |
| Namespace cap | A caller with more than 20,000 allowed namespace names gets an error, not a list. |
| Fetch size | The service reads each page of an allowed-set fetch token by token. This applies to Steve, to the project list, and to the namespace list of the projects. The service keeps only the name and the two `field.cattle.io/projectId` values of each namespace. The fetch fails with a 502 error when a page is larger than 32 MiB. It also fails when one string or number of a page is larger than 2 MiB. The fetch thus does not fail because of the size of the labels and the annotations of a namespace. It also fails when the answer of the rules review is larger than 2 MiB. For the namespace list of the projects, the caller gets the name selector instead, see item 4 of List namespaces. |
| Fan-out cap | A cluster-wide list gets a 403 error, without a fan-out, when the caller has more than `--fanout-max-namespaces` allowed namespaces. |
| Watch cap | A cluster-wide watch gets a 403 error, without a merge, when the caller has more than `--fanout-max-watch-namespaces` allowed namespaces. |
| Stream cap | A namespace watch or a cluster-wide watch gets a 503 error when the service has `--max-watches` open watch streams. It also gets a 503 error when the caller has `--max-watches-per-caller` open watch streams. A cluster-wide watch gets a 429 error with a `Retry-After` of 10 s when it needs more upstream watch connections than `--fanout-max-watch-connections` or `--fanout-max-watch-connections-per-caller` leave. The client retries. |
| Merged watch end | A merged cluster-wide watch ends when one upstream watch ends. It also ends when the caller loses an allowed namespace, or when the caller gains a namespace and the allowed set goes above `--fanout-max-watch-namespaces`. It also ends when the re-reads of the allowed set fail at two ticks in a row, for example during a Steve outage. It also ends when an upstream event is above 3 MiB. In these four cases, the service first sends an `ERROR` event with the Status 410 `Expired`, so that a client with an informer lists again. The stream also ends, without an `ERROR` event, when its client does not take an event within 30 s, or within 3 s while all event slots of the service are in use. The service adds a namespace that the caller gains to the open stream, with an `ADDED` event for each object that exists in it. |
| Merged watch bookmark | The service does not send a `BOOKMARK` event on a merged cluster-wide watch, also when the client asks for one. A watch-list gets the one `BOOKMARK` event that marks the end of its initial events. |
| Empty answer | A cluster-wide list of a namespaced kind gets an empty collection, not Forbidden, when the caller cannot see an object of that kind. |
| Self-check | For `kubectl auth can-i list namespaces`, the answer is yes when the caller has at least one allowed namespace. The answer of RBAC is no. With `--fanout` on, the same is true for a cluster-wide `list` and `watch` of any named resource. This includes a cluster-scoped resource, but a list of that resource still gets its 403 error. |
| ServiceAccount caller | A caller with a ServiceAccount token gets the namespaces in the `resourceNames` of the RBAC rules of its ClusterRoleBindings that grant `get` on `namespaces`. The caller does not get a namespace from a RoleBinding. When such a rule does not have names, the caller gets the native 403 error, not an empty list. The same applies when the caller does not have such a rule. |
| Denied fetch | When the fetch of the allowed set gets a 401 or 403 error, the caller gets the native 403 error of its request. The caller also gets the message of that error. The caller does not get the answer of Steve or of the rules review. |
| Fetch rate | Above `--fetch-rate`, the service waits up to 5 s for a free token before a fetch of an allowed set. When the service does not get a free token within 5 s, the caller gets a 429 Status. The service applies the limit per caller, `--fetch-rate-per-caller`, first, with the same wait and the same 429 Status. The service does not take a token of the shared limit for a fetch that it throttles on the limit per caller. For waits that start at the same time, the service reserves a token for each wait. A wait gets the 429 Status only when its token is more than 5 s away. The re-read of an open watch does not wait for the shared limit. It waits for the limit per caller only. Fetches of other tokens that the cache does not keep can empty the shared limit. A merged watch ends when its re-reads fail. After the rate limits, the service reads the user of a Rancher caller with a SelfSubjectReview. The fetch then waits up to 5 s for one of 4 slots, and for one of the 2 slots of that user. With the slots, the service limits the fetches that run at the same time. For a token whose user the service cannot read, the limit is the 2 slots of the credential. When the fetch does not get its slots within 5 s, the caller gets a 429 Status. The service then gives back the tokens that the fetch took from the rate limits. |
| Trust level | The service is a privileged component. It uses the service token for the filtered namespace list and for the watch stream. |
| Project scope | A project selector contains the projects of the requested cluster only. The project part of a Rancher project id is unique inside one cluster, and the `field.cattle.io/projectId` label of a namespace contains that part only. |

## Logging

The service writes JSON logs to stderr. It writes one line per intercepted request. When the file `/sys/fs/cgroup/memory.max` contains a number and `GOMEMLIMIT` is not set, the service writes an `info` line with the field `limit_bytes` at the start. The field contains the soft memory limit of the Go runtime, 60 percent of that number. The soft limit does not count the memory that the kernel holds for the sockets of the service, so the service keeps 40 percent for those buffers.

A log line for a namespace list and a log line for a collection have the fields `cluster`, `outcome`, `status`, `count`, `watch`, and `duration_ms`. The value of `outcome` is `native`, `filtered`, `passthrough`, `denied`, `fanout`, `empty`, `capped`, or `error`. The field `count` is present only for the outcome `filtered`, `fanout`, `empty`, or `capped`. For a watch, the service writes the outcome `empty` when it starts a merged stream without an upstream watch. The request metrics have the same `outcome` attribute. A log line for a collection also has the field `resource`, with the kind of the requested collection.

A Status body that the service writes for an error does not contain an internal address, a name from a certificate, or a file path. For an error of the connection to Rancher, the message is `the upstream request failed`. The log line contains the full error.

A log line for a review has the fields `cluster`, `outcome`, and `status`. The value of `outcome` is `passthrough`, `native`, `granted`, or `error`.

Both kinds of log line have the field `user`, with the Rancher user id of the caller from a SelfSubjectReview. The field is present only when the service resolves that id. For a ServiceAccount caller, `user` is the subject of the token, for example `system:serviceaccount:<namespace>:<name>`. The service reads that subject from the payload of the token. It does not verify the subject. The service learns only from the rules review that the token authenticates. The service uses that subject for these items:

- the watch slots, the in-flight slots, the event slots, and the upstream watch connections of the caller,
- the fetch limit per caller and the fetch slots of the caller, from the first fetch of each token, also when the rules of the caller do not contain a namespace,
- the field `user` of the log lines,
- the span attribute `drover.user`.

The missing verification matters only when another JWT authenticator of the cluster accepts a token whose `sub` claim starts with `system:serviceaccount:`. The caller of such a token then counts against the fetch limit and the fetch slots of that ServiceAccount. Before the first fetch, the native 403 of the request shows that Rancher accepts the token. The other items need a second condition: the identity of that token has a ClusterRoleBinding that gives `get` on `namespaces` with `resourceNames`. Without such a binding, the allowed set is denied. The caller then gets the native 403 error. When both conditions are true, the caller of such a token counts against the other limits of that ServiceAccount. Its log lines and spans contain the name of that ServiceAccount. A metric attribute does not contain the user name, because a user name has an unbounded value set. When an attribute has an unbounded value set, the cardinality of the metric is unbounded.

The service never logs a token, a cookie, a request body, or a header value outside a fixed set of names. Of a websocket handshake, it logs only these values:

- whether the subprotocol of the answer to a namespace watch is `base64.binary.k8s.io`, in the field `base64` of a `debug` line,
- the subprotocol of a merged watch, which is `binary.k8s.io`, `base64.binary.k8s.io`, or empty, at the `debug` level,
- the name of the websocket extension of an answer to a namespace watch, `permessage-deflate` or `other`. The name is in the field `extension` of the `error` line for that extension, and in the field `error` of the line for a failed new upstream watch.

The one exception is the `proxy error` line of the reverse proxy. The field `error` of that line contains an `Upgrade` value in these cases:

- The `Upgrade` value of the request has a character that is not printable ASCII ("client tried to switch to invalid protocol").
- The `Upgrade` value of the answer has a character that is not printable ASCII ("backend tried to switch to invalid protocol").
- The upstream switches to another protocol than the request asks for. The field then contains the `Upgrade` value of the request and of the answer.

The service logs a namespace name at the `debug` level. At the `info` level, it logs a namespace name only in these cases:

- The service adds a namespace to a merged watch.
- A merged watch ends because an upstream watch ended.
- A merged watch ends because an upstream event is above the size limit. That line also has the field `limit`, in bytes.

The service writes an `info` line with `cluster`, `resource`, and `gained` when it ends a merged watch because the gained namespaces are above the limits of the upstream watch connections. The field `gained` is the count of the gained namespaces.

The service writes an `info` line with `cluster`, `resource`, and `timeout` when it ends a merged watch because no re-read of the allowed set succeeded within `timeout`. It writes an `info` line with the same fields when it ends a merged watch because the client did not take an event within `timeout`. For a client that does not take an event, `timeout` is 30 s, or 3 s while all event slots are in use.

The service writes an `info` line with `cluster`, `lost`, and `gained` when it gives a namespace watch a new upstream watch. The fields `lost` and `gained` are the counts of the changed names. The service writes an `info` line with `cluster` when it ends a namespace watch after the allowed set of the caller changes. That line has the field `error` when the new upstream watch failed. The service also writes an `info` line with `cluster` when it ends a namespace watch after a re-read of the allowed set. This applies to a 401 error and to a 429 error. The line of a 429 error has the field `limit`.

The service writes a `debug` line with `cluster`, `type`, and `namespace` for each `ADDED` or `DELETED` event that it writes itself. It writes a `debug` line with `cluster`, `namespace`, and `status` when it keeps a watch open on a lost namespace. This applies to a watch that takes no event of the service, when the upstream watch sent the `DELETED` event.

The service writes a `warn` line when the privileged list request gets a 403 error. The cause is that the service user does not have the permission to list namespaces.

The service writes a `warn` line with `cluster` and `error` when the namespace list of the projects of a caller is too large. Fetch size has the limits. The caller then gets the name selector. The cause can be a namespace of another project with the label of a project of the caller and with large metadata.

The service writes a `debug` line with `cluster` and `bounded` when the rules of a ServiceAccount caller do not contain a namespace name. The field `bounded` is false when a rule grants `get` on `namespaces` without names. The service writes a `debug` line with `cluster` and `reason` when the API server marks the result of the rules review as incomplete. For example, the API server does this when an authorizer other than RBAC runs in the cluster.

The service writes a `warn` line with `cluster` and `error` when it ends a namespace watch because of an event above the size limit.

The service writes a `warn` line with `cluster` and `error` when an upgraded namespace watch ends because of an error of the upstream stream. Examples of such an error are a message that is neither JSON nor base64 text, and a reset of the upstream connection.

A log line has `trace_id` and `span_id` when the request has a span.

## Telemetry

When a request has a `traceparent` header, the service continues that trace. When the header is absent, the service starts a span. A request span has a child span for the Steve call, the project list, and the namespace list of the visible projects. It also has a child span for the rules review, the privileged list, and the privileged watch.

The service names a span after the method and a path template, for example `GET /k8s/clusters/{cluster}/api/v1/pods`. The server span has that template in the attribute `http.route`. A collector that builds a span name again from the semantic conventions reads that attribute. Without the attribute, such a collector gives the span the method alone as its name. With the attribute, the name from the collector and the name from the service are the same.

The service replaces the cluster id, a namespace name, and an object name with a placeholder, because each of them has an unbounded value set. The service keeps the api group, the version, and the resource name in the template. These parts contain what the request is for. The api surface of a cluster is bounded.

Search a trace on `resource.service.name`, not on the span name. The service takes the value of that attribute from `--service-name`.

The service exports `url.full` on a client span without its query, so the trace backend never gets a namespace name from the privileged list.

With `--otlp-endpoint` set, the service also exports these metrics:

| Metric | Kind | Unit | Attributes |
| --- | --- | --- | --- |
| `drover.filter.requests` | Counter | `1` | `path`, `outcome`, `drover.cluster`, `watch` |
| `drover.filter.request.duration` | Histogram | `s` | `path`, `outcome`, `drover.cluster`, `watch` |
| `drover.filter.watches.open` | UpDownCounter | `1` | |
| `drover.filter.watches.rejected` | Counter | `1` | `drover.cluster`, `limit` |
| `drover.filter.events.dropped` | Counter | `1` | `drover.cluster` |
| `drover.filter.fetch.throttled` | Counter | `1` | `limit` |
| `drover.filter.fanout.namespaces` | Histogram | `1` | `drover.cluster` |
| `drover.filter.fanout.capped` | Counter | `1` | `drover.cluster` |
| `drover.filter.fanout.skipped` | Counter | `1` | `drover.cluster` |

In `drover.filter.watches.rejected`, the service counts each watch that it refuses with a 503 error because of a watch limit. It also counts each cluster-wide watch that it refuses with a 429 error because of a connection limit. The `limit` attribute is `shared` for `--max-watches`, and `caller` for `--max-watches-per-caller`. It is `connections` for `--fanout-max-watch-connections`, and `caller_connections` for `--fanout-max-watch-connections-per-caller`. The service also counts in this metric an upgraded stream that it ends because of a websocket extension. The service records that count without a `limit` attribute.

The value of the `drover.cluster` attribute of the two request metrics is the cluster id only for a known cluster. A cluster is known after Steve answers a namespace list for it, or after a rules review contains a namespace in it. For every other request, the value is `unknown`, because a client can put any string in the path, also before authentication. When a metric attribute has an unbounded value set, the cardinality of the metric is unbounded.

The `limit` attribute of `drover.filter.fetch.throttled` is `caller` for the limit per caller, and `shared` for the shared limit. It is `parallel` for the limit of the fetches that run at the same time.

## Shutdown

On SIGTERM or SIGINT, the service drains before it stops:

1. The service marks itself not ready. From that point, the service answers `/readyz` with status 503.
2. The service ends every open watch stream with a clean end of the stream. An upgraded stream first gets a websocket close frame with status 1000. A client then lists and watches again, without an error.
3. The service stops the HTTP server within the `--shutdown-grace` period. For an upgraded stream, the service waits at most 5 s until the client reads the close frame, before the server stops.

The exit code is non-zero only when the server does not stop in time.
