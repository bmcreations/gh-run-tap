# Source

These four `workflow_run` payloads are copied unchanged from
[octokit/webhooks](https://github.com/octokit/webhooks), path
`payload-examples/api.github.com/workflow_run/`, commit
`bc5f6fd16b0df0e3058512e7d44dcba9ba3e0bb0`. That repository is MIT licensed;
its licence is in `LICENSE` next to this file.

| File | Bytes |
|---|---|
| `completed.payload.json` | 21908 |
| `completed.with-pull-requests.payload.json` | 22625 |
| `requested.payload.json` | 21900 |
| `requested.with-conclusion.payload.json` | 21916 |

The receiver's body cap is 1 MiB (1048576 bytes). octokit has no
`in_progress` example; tests derive one from `requested.payload.json`.
