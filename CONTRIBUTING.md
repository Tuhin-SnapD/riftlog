# Contributing

Issues are labelled and kept small on purpose: pick one, say you are taking it,
and open a PR.

## Ground rules

- Every claim about correctness needs a Maelstrom run behind it. If you change a
  service, run the matching workload and paste the verdict from `results.edn`.
- `make build` and `gofmt -l .` must be clean.
- CI runs the workloads in `.github/workflows/maelstrom.yml`. A red workload is a
  real regression, not a flake, unless you can show the same failure on `main`.
- Keep the README's evidence table true. If you add a workload, add its row with
  the numbers your run produced.

## Layout

- `cmd/<service>/main.go` is one Maelstrom node binary per service.
- `internal/maelstrom` is the shared runtime; keep it free of service logic.
- `scripts/run-workloads.sh` is the single source of truth for how each workload
  is invoked.
