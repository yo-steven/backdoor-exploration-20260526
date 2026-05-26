# backdoor-exploration-20260526

This repo is a learning experiment by Steven Li based on [ajsai47/backdoor](https://github.com/ajsai47/backdoor).

It is not affiliated with the original project. It records one day's experiment with the codebase.

## What's different from upstream

- **Added retry with exponential backoff to `complete` and `stream`** in `src/proxy/client.py`. Transient status codes (429, 5xx) and transport errors are retried up to `provider_max_retries` (default 3) with a 2^attempt sleep. Non-retryable errors (400, 404) still raise immediately.
- **Added `provider_max_retries` configuration option** to `src/proxy/config.py` (default 3, set to 0 for fail-fast behavior).
- **Added a test suite** (`tests/test_client.py`) covering retry on 429, 500, transport errors, exhaust retries, and non-retryable errors for both complete and stream methods. Tests use `AsyncMock` and run with pytest.
- **File count**: 3 files changed (2 modified, 1 added). Lines added: ~150 (client.py rewrite ~80, config.py +3, test file ~70). Lines removed: ~10.

## Status

This repo is not maintained. Issues filed here will not be addressed. If you want the maintained version of the project, use [the upstream repo](https://github.com/ajsai47/backdoor).

If something here is useful, port it upstream yourself or open an issue on the upstream repo with a link to this work.



## License

The original LICENSE file is preserved verbatim in this repository.

## Upstream attribution

Original project: ajsai47/backdoor
Upstream commit at fork time: 7f9765aed856cfebc345df0c5312b78857d7fe5e
