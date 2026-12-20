# Experiment summary

p50/p95 use the nearest-rank method on the available observations; `n` is reported alongside every percentile.

## Simulated recovery experiments

Source: `experiments/results/recovery_experiments.json`; runs: 5; generated at: 2026-12-20T19:07:14.435+00:00.

### Completion time with and without failure

| Scenario | n | Statuses | Completion p50 (s) | Completion p95 (s) | Mean (s) | Min (s) | Max (s) | Overhead p50 (s) | Overhead p95 (s) |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| baseline | 5 | SUCCEEDED=5 | 0.141 | 0.172 | 0.147 | 0.141 | 0.172 | 0.000 | 0.000 |
| between_steps_kill | 5 | SUCCEEDED=5 | 2.343 | 2.500 | 2.344 | 2.219 | 2.500 | 2.171 | 2.359 |
| next_activity_gated_kill | 5 | SUCCEEDED=5 | 4.172 | 4.172 | 4.163 | 4.141 | 4.172 | 4.015 | 4.031 |
| tool_kill | 5 | SUCCEEDED=5 | 4.172 | 4.172 | 4.169 | 4.156 | 4.172 | 4.030 | 4.031 |
| llm_kill | 5 | SUCCEEDED=5 | 4.156 | 4.172 | 4.162 | 4.156 | 4.172 | 4.015 | 4.031 |
| lost_publish_ack | 5 | SUCCEEDED=5 | 1.125 | 1.141 | 1.131 | 1.125 | 1.141 | 0.984 | 1.000 |
| lost_publish_ack_kill | 5 | SUCCEEDED=5 | 4.109 | 4.141 | 4.112 | 4.093 | 4.141 | 3.968 | 4.000 |
| transient_retries | 5 | FAILED=5 | 3.078 | 3.094 | 3.081 | 3.078 | 3.094 | 2.937 | 2.953 |
| permanent_error | 5 | FAILED=5 | 0.062 | 0.063 | 0.059 | 0.047 | 0.063 | -0.079 | -0.078 |

### Recovery time after worker restart

| Scenario | n | kill→restart p50 (s) | kill→restart p95 (s) | restart→resumed p50 (s) | restart→resumed p95 (s) | restart→completion p50 (s) | restart→completion p95 (s) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| between_steps_kill | 5 | 2.093 | 2.297 | 0.032 | 0.047 | 0.125 | 0.140 |
| next_activity_gated_kill | 5 | 2.063 | 2.125 | 0.922 | 0.969 | 2.016 | 2.078 |
| tool_kill | 5 | 2.078 | 2.219 | 0.906 | 0.953 | 2.031 | 2.078 |
| llm_kill | 5 | 2.046 | 2.094 | 0.922 | 0.953 | 2.047 | 2.078 |
| lost_publish_ack_kill | 5 | 2.078 | 2.750 | 0.860 | 0.921 | 1.906 | 1.968 |

### Repeated physical calls

| Scenario | n | Repeated LLM mean | Repeated LLM max | Repeated tool mean | Repeated tool max | Repeated publish mean | Repeated publish max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| baseline | 5 | 0.000 | 0.000 | 0.000 | 0.000 | 0.000 | 0.000 |
| between_steps_kill | 5 | 0.000 | 0.000 | 0.000 | 0.000 | 0.000 | 0.000 |
| next_activity_gated_kill | 5 | 1.000 | 1.000 | 0.000 | 0.000 | 0.000 | 0.000 |
| tool_kill | 5 | 0.000 | 0.000 | 1.000 | 1.000 | 0.000 | 0.000 |
| llm_kill | 5 | 1.000 | 1.000 | 0.000 | 0.000 | 0.000 | 0.000 |
| lost_publish_ack | 5 | 0.000 | 0.000 | 0.000 | 0.000 | 1.000 | 1.000 |
| lost_publish_ack_kill | 5 | 0.000 | 0.000 | 0.000 | 0.000 | 1.000 | 1.000 |
| transient_retries | 5 | 0.000 | 0.000 | 2.000 | 2.000 | 0.000 | 0.000 |
| permanent_error | 5 | 0.000 | 0.000 | 0.000 | 0.000 | 0.000 | 0.000 |

### Duplicate logical publications

| Scenario | n | SQLite rows for key (values) | Duplicate logical publications (total) | Publication IDs | Expected IDs ok | Duplicate flags |
| --- | ---: | --- | ---: | ---: | --- | --- |
| baseline | 5 | 1, 1, 1, 1, 1 | 0 | 5 | True | False, False, False, False, False |
| between_steps_kill | 5 | 1, 1, 1, 1, 1 | 0 | 5 | True | False, False, False, False, False |
| next_activity_gated_kill | 5 | 1, 1, 1, 1, 1 | 0 | 5 | True | False, False, False, False, False |
| tool_kill | 5 | 1, 1, 1, 1, 1 | 0 | 5 | True | False, False, False, False, False |
| llm_kill | 5 | 1, 1, 1, 1, 1 | 0 | 5 | True | False, False, False, False, False |
| lost_publish_ack | 5 | 1, 1, 1, 1, 1 | 0 | 5 | True | True, True, True, True, True |
| lost_publish_ack_kill | 5 | 1, 1, 1, 1, 1 | 0 | 5 | True | True, True, True, True, True |
| transient_retries | 5 | 0, 0, 0, 0, 0 | 0 | 0 | True | n/a |
| permanent_error | 5 | 0, 0, 0, 0, 0 | 0 | 0 | True | n/a |

### Publication IDs by run

| Scenario | Run | Job ID | Publication ID | SQLite rows for key | Duplicate logical publications |
| --- | ---: | --- | --- | ---: | ---: |
| baseline | 0 | job-0cee7be2-7c37-40ea-89e6-8e301056af6e | pub-35532cf60d5a8b9b | 1 | 0 |
| baseline | 1 | job-12e18bdd-c13f-4c95-b98d-14b537551b97 | pub-d6f22ad79e9b0f94 | 1 | 0 |
| baseline | 2 | job-c60315d7-080e-4861-be3c-37c676b2834d | pub-7f4e35bd46bea371 | 1 | 0 |
| baseline | 3 | job-cad625d7-2ced-4fc9-9c3f-ddd973c9547b | pub-7269e58a46fff5fb | 1 | 0 |
| baseline | 4 | job-ff33107a-d113-416d-b361-0b02d7fbac80 | pub-e887f062b45bab39 | 1 | 0 |
| between_steps_kill | 0 | job-a11bc0a6-8386-48d9-bebb-9161cc91a47c | pub-5e1abb7e7526970a | 1 | 0 |
| between_steps_kill | 1 | job-173c5f71-5a4f-489f-b292-3f5dccdbb6c3 | pub-f363e9e5fe423e89 | 1 | 0 |
| between_steps_kill | 2 | job-ba903306-8586-4b05-9a81-dac421572545 | pub-49d7ce18cc1a0ac7 | 1 | 0 |
| between_steps_kill | 3 | job-83a48fc2-6757-4687-a81e-0d959f993939 | pub-1ba62afcbfaacba9 | 1 | 0 |
| between_steps_kill | 4 | job-9c76990c-4003-4721-8a44-cee672018b8b | pub-4819f2c5dee90197 | 1 | 0 |
| next_activity_gated_kill | 0 | job-e2f7c017-71c3-42a5-a018-9174eb07e7cc | pub-9e21ec815a91946b | 1 | 0 |
| next_activity_gated_kill | 1 | job-a7972068-fb49-4b9e-bd9e-bc481263d92c | pub-41eb8d08808e53a3 | 1 | 0 |
| next_activity_gated_kill | 2 | job-09d8c354-4471-4787-afb8-a07265885712 | pub-9a57b3832dc4ace5 | 1 | 0 |
| next_activity_gated_kill | 3 | job-a325650f-f435-4e4c-9ecc-7653cbcbade2 | pub-2f0589fd90e2e7bb | 1 | 0 |
| next_activity_gated_kill | 4 | job-80927ee9-93ea-4325-a134-18810284aaa8 | pub-7ade199bdf8f4466 | 1 | 0 |
| tool_kill | 0 | job-5d5c94aa-7012-4540-af22-d400639b40ae | pub-3cf69acb510bebb9 | 1 | 0 |
| tool_kill | 1 | job-e241cf45-384b-4fc7-817f-87e20abce5a3 | pub-12b83ab730000d13 | 1 | 0 |
| tool_kill | 2 | job-ed22b2b8-b18f-41f1-a171-0910e29246d2 | pub-ee7e05b06b71baec | 1 | 0 |
| tool_kill | 3 | job-14065076-69ff-441a-8e55-d7a883199e4a | pub-295d179ff3b7d389 | 1 | 0 |
| tool_kill | 4 | job-e9df0021-d0f3-4b0d-9c68-20ec993609ef | pub-e45e833e78fc0218 | 1 | 0 |
| llm_kill | 0 | job-a52ea8c3-44bc-48d4-8e1d-c240fe255a9c | pub-f8af82fc142fa5eb | 1 | 0 |
| llm_kill | 1 | job-5dd51ce4-9aff-4526-83a7-e166324db5f5 | pub-95c39872c65b4a82 | 1 | 0 |
| llm_kill | 2 | job-99001785-7b36-4be5-8eae-ffbb2717e898 | pub-d348accd14dc8384 | 1 | 0 |
| llm_kill | 3 | job-ae5bd435-d319-41a1-9357-6c569becdefb | pub-0470ebc09210984c | 1 | 0 |
| llm_kill | 4 | job-f4dd70fe-0605-417f-b0b8-01794f068c0b | pub-3f7236d5366633d9 | 1 | 0 |
| lost_publish_ack | 0 | job-8d1b0274-16a8-4545-913a-4786cdf874f7 | pub-e21f29a772b4d2d9 | 1 | 0 |
| lost_publish_ack | 1 | job-af63e59c-8a01-4974-a064-c8b986d47e02 | pub-6d88b5205cf165c3 | 1 | 0 |
| lost_publish_ack | 2 | job-79de09c7-5286-4bd6-8834-bd213293487f | pub-3871544bbad87e2b | 1 | 0 |
| lost_publish_ack | 3 | job-680f34ff-d7ec-4159-8b80-daf8c61bf7aa | pub-0037cef3ef2464a5 | 1 | 0 |
| lost_publish_ack | 4 | job-ac2a1d99-7138-47a0-a5df-3d45c5768c2c | pub-780f6e4d4fb6ea21 | 1 | 0 |
| lost_publish_ack_kill | 0 | job-b2db8671-179d-4f16-a3aa-d9f650d9f199 | pub-33bef6b025506e1b | 1 | 0 |
| lost_publish_ack_kill | 1 | job-4b6a88c4-53e9-4387-9418-b57be5b198a3 | pub-026979d15c5f5c67 | 1 | 0 |
| lost_publish_ack_kill | 2 | job-115d30d0-52bd-4e6e-aff1-ec137e4d38c1 | pub-93720ee05f9d642c | 1 | 0 |
| lost_publish_ack_kill | 3 | job-5c02067a-f2eb-4588-aefa-f982dd771a32 | pub-7133301b48565693 | 1 | 0 |
| lost_publish_ack_kill | 4 | job-572cea2d-a20e-41dd-a7f4-95cb44941f62 | pub-5d4b62c73ac4fd09 | 1 | 0 |

## Real-LLM experiments

Source: `experiments/results/real_llm_experiments.json`; runs: 1; model: `qwen/qwen3.5-flash-02-23`; generated at: 2026-12-20T19:10:17.259+00:00.

Pricing: No pricing is documented for the configured router/model; monetary cost is not computed.

### Real-LLM job results

| Scenario | n | Status | Answer | Duration (s) | LLM attempts | LLM completed | Repeated LLM | Tool attempts | Publish attempts | SQLite rows | Duplicate logical pubs | Publication ID |
| --- | ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| baseline | 1 | SUCCEEDED | Sam Bankman-Fried | 11.281 | 3 | 3 | 0 | 2 | 1 | 1 | 0 | pub-3a13596fd06636f3 |
| llm_kill | 1 | SUCCEEDED | Sam Bankman-Fried | 31.125 | 4 | 3 | 1 | 2 | 1 | 1 | 0 | pub-ee160f8859a099d0 |

### Real-LLM tokens and recovery

| Scenario | Input tokens | Output tokens | Total tokens | Additional LLM calls due to recovery | Observed additional tokens due to recovery | kill→restart (s) | restart→resumed (s) | restart→completion (s) | Decide timeout (s) | Attempt 1 usage observable |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| baseline | 7928 | 105 | 8033 | 0 | 0 | n/a | n/a | n/a | n/a | None |
| llm_kill | 7928 | 105 | 8033 | 1 | 1704 | 2.203 | 18.770 | 28.859 | 20.000 | False |

### Real-LLM token usage by observed call

| Scenario | Step | Attempt | Input tokens | Output tokens | Total tokens | Model |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| baseline | 0 | 1 | 1663 | 41 | 1704 | qwen/qwen3.5-flash-02-23 |
| baseline | 1 | 1 | 3079 | 59 | 3138 | qwen/qwen3.5-flash-02-23 |
| baseline | 2 | 1 | 3186 | 5 | 3191 | qwen/qwen3.5-flash-02-23 |
| llm_kill | 0 | 2 | 1663 | 41 | 1704 | qwen/qwen3.5-flash-02-23 |
| llm_kill | 1 | 1 | 3079 | 59 | 3138 | qwen/qwen3.5-flash-02-23 |
| llm_kill | 2 | 1 | 3186 | 5 | 3191 | qwen/qwen3.5-flash-02-23 |

### Real-LLM publication IDs

| Scenario | Run | Job ID | Publication ID | SQLite rows for key | Duplicate logical publications |
| --- | ---: | --- | --- | ---: | ---: |
| baseline | 0 | job-real-0e958870-1822-4976-be94-0a3d6d2ba441 | pub-3a13596fd06636f3 | 1 | 0 |
| llm_kill | 0 | job-real-fa8afc1f-4dc1-4ef0-8d2b-55388c06993f | pub-ee160f8859a099d0 | 1 | 0 |

## Verification

All invariant checks passed: expected statuses, zero duplicate logical publications, at most one SQLite row per idempotency key, and publication IDs matching `pub-` + `sha256(idempotency_key)[:16]`.
