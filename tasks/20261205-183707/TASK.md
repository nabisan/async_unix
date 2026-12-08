# Thread pool for blocking calls

- STATUS: CLOSED
- PRIORITY: 30

Regular files, DNS. Results return through the inbox; never run a cycle
on a worker thread.

Done in v0.3.0: `Handle::blocking`, `Blocking<T>`, `Config::threads`.
