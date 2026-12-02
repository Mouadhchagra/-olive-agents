# Smart irrigation: a streaming pipeline with an LLM agent

Big Data II · Mini-project · Pair: Mouadh Chagra / Med Slim Issa · GTE3.1

## 1. Architecture

```
simulator (24 sensors) ──► Kafka "soil-readings" ──► Spark Structured Streaming (stream_job.py)
                                                          │                     │
                                     Parquet archive ◄────┘                     ▼
                                     data/readings (per day)           Kafka "plot-status"
                                            │                                   │
                                            ▼                                   ▼
                              Q&A agent (agent_qa.py)              Python rule classify() (semantic.py)
                              tools: daily_moisture,               state = ok / dry / wet / sensor_fault
                              driest_plots, hourly_moisture                     │  only if the state CHANGES
                                            │                                   ▼
                                         farmer ◄── Kafka "agent-reports" ◄── Monitoring agent (Qwen 2.5 3B)
                                        (decides)                       tools: get_plot_info, get_rain_forecast
```

| Part | File | What we wrote |
|---|---|---|
| A · TODO 1 | `stream_job.py` | watermark 10 min on `ts`, `groupBy(window(ts, 10 min), plot_id)`, `avg` (rounded), `min`, `count` |
| A · TODO 2 | `stream_job.py` | `key` = plot_id, `value` = `to_json(struct(window_start, plot_id, avg, min, n))` |
| B · TODO 3 | `semantic.py` | the rule: min ≤ 1 % → `sensor_fault`; avg < min of plot → `dry`; avg > max → `wet`; else `ok` |
| B · TODO 4 | `agent_monitor.py` | `get_plot_info` returns `plot_info(plot_id)` as JSON |
| B · TODO 5 | `agent_monitor.py` | system prompt: role, reader, call `get_plot_info` first, numbers, ONE action, never a valve |
| B · TODO 6 | `agent_monitor.py` | the question (plot, window, avg, min, n, state) → `agent.invoke` → `structured_response` |
| C | `agent_qa.py` | 2 new tools: `driest_plots(day)` and `hourly_moisture(plot_id, day)` (ignore readings ≤ 1 %) |
| Bonus | `agent_monitor.py` | the prompt makes the agent call `get_rain_forecast` before advising irrigation (≥ 10 mm → wait) |

Tests: `FAKE_LLM=1 python tests/test_scenarios.py` → **3/3 scenarios passed** (our code is right).
With Qwen 2.5 3B (3 runs, same result each time): **P3 FAIL** (level `warning` instead of `alert`; it
called `get_plot_info` and `PlotReport` in the same turn, so it wrote the report before reading the
range: "normal range of 15.9 % to 17.4 %"), then **P1 stops the test**: Qwen answered in plain text
instead of calling `PlotReport`, so `structured_response` is `None` (`AttributeError`). See Q5.

## 2. Answers

**Q1 · Why a watermark?** Spark groups by *event time* (the `ts` written by the sensor), not by
arrival time. A reading can arrive late, so Spark must know when a 10-minute window is *finished*.
The watermark says "a reading can be at most 10 minutes late": when Spark has seen a reading
with `ts` ≥ end of window + 10 min, the window is closed, its result is sent **once** to
`plot-status` (append mode) and its state is deleted from memory. Readings later than that are dropped.
Without a watermark: (1) Spark refuses append mode with an aggregation (AnalysisException),
because it never knows if a window is final; (2) in update/complete mode it would keep every
window in memory forever (the state grows without limit) and send a window several times with
incomplete values (n_readings < 4) — the agent would react to half-finished numbers.

**Q2 · Why is the state decided by a Python rule, not by the LLM?** Comparing 17.4 with 22 is
not a language task. The rule is always right, always gives the same answer, costs 0 call
(≈ 0.00002 s instead of ≈ 8 s), and can be tested (`test_scenarios.py`). An LLM samples tokens:
it can say "17.4 is above 22", and two runs can give two answers (Course 1: "the prompt steers
the model, it never forces it"). The LLM is used only for what needs language: explaining to
the farmer. Also, a wrong state could make the farmer irrigate for nothing: a decision like
this must be checkable.

**Q3 · Why call the agent only when the state changes?** 6 plots send a status every
10 minutes of farm time = every ~1 s of real time, so about 6 messages per second. One report
takes 10–30 s on a laptop (and Ollama answers one request at a time). Calling it on every
message would build a queue that never empties, and the farmer would receive the same "P1 is ok"
hundreds of times. Course 3: total time = calls × (read + write) — the best optimisation is
*one call fewer*. Same state → same report, so we skip the call (like a cache). In our run
(240 rounds = 40 h of farm time, **1 422 plot-status messages**) the LLM was called **14 times** (instead of 1 422).
It should be 2 (P5 → `sensor_fault`, P3 → `dry`), but we saw that Spark sends the windows of one
micro-batch out of order: after the P5 alert of window 16:00, the "ok" window 15:50 arrived, so
the state went back to ok (one more call), then fault again at 16:10 (one more call), etc.

**Q4 · P5 after S18 breaks.** S18 sends 0.0, so the average of P5 becomes
(27 + 27 + 27 + 0) / 4 ≈ 20.3 % instead of ≈ 27 %: the average is false and is now just
above the minimum of P5 (20 %). And as long as the state is `sensor_fault`, a real drying of
P5 is hidden. **Fix** (in Spark): compute the average only on valid readings, and count the
faulty ones apart:
`F.avg(F.when(F.col("soil_moisture") > 1, F.col("soil_moisture")))` (avg ignores nulls),
`F.sum(F.when(F.col("soil_moisture") <= 1, 1).otherwise(0)).alias("n_faulty")`, and
`F.collect_set(F.when(F.col("soil_moisture") <= 1, F.col("sensor_id")))` to know *which* sensor
is broken. Then the rule can say "sensor S18 is broken" AND still check if P5 is dry.

**Q5 · One limit of our agents.** The monitoring agent cannot say *which* sensor is broken:
`plot-status` only contains the average and the minimum of the plot, not the sensor ids
(an agent only sees its slice of the state — Course 1, principle 9). So it can only say
"check the sensors of P5", not "check S18". Observed with Qwen 2.5 3B: **it invents numbers** even
after calling the tool: P5 "normal range 0.0 % - 100.0 %", P3 "19.5 % to 21.7 %" (the real ranges are
20–35 % and 22–38 %); it says "no rain is expected" for P3 while 12 mm are forecast; once it advised
"check sensor S18" for P3 (S18 is in P5: copied from the example in the `PlotReport` description).
It also sometimes answers in plain text instead of `PlotReport`: then `structured_response` is `None`,
and `main()` sends "LLM unavailable: AttributeError" (5 of the 14 reports). It gave level `warning`
for a dry plot. A report takes ≈ 8–25 s. The **state** stays right because it comes from the Python
rule (Q2); the text of a 3B model must be checked by the farmer.

**Q6 · Part C questions and answers.**

1. "Which plot was the driest on 2026-07-01?" (tool `driest_plots`) → *"On 2026-07-01, plot P6 was
   the driest with an average soil moisture of 24.0%."* Correct (P6 24.0, P3 24.6, P5 27.0).
2. "How did the moisture of P3 change on 2026-07-01?" (tool `hourly_moisture`) → *"The moisture of P3
   decreased gradually from 29.6% at 06h to 19.3% at 23h on 2026-07-01."* Correct.
3. "What was the minimum moisture of P5 each day?" (tool `daily_moisture`) → *"The minimum moisture
   of plot P5 each day was 0.0% on both 2026-07-01 and 2026-07-02."* **Wrong.**

The 3rd answer is wrong: the given tool `daily_moisture` does not remove the 0.0 values of the
broken sensor S18, so the minimum of P5 is 0.0 % on both days. The real minimum (valid readings)
is 23.9 % on 07-01 and 23.8 % on 07-02: P5 was never dry. The model only repeats what the tool
returns ("fix the data before you blame the model"). Our own tools filter readings ≤ 1 %, the same
rule as `classify()`; `daily_moisture` should do it too. Answer 1 is also a trap for the farmer:
P6 has the lowest number, but its normal range is 18–32 %, so it is fine; the plot in trouble is
P3, which is below its own minimum (22 %) from about 17:40.

## 3. Agent reports (copied from `python agent_monitor.py`, run of 2026-12-02)

```
[ALERT] P5 · Plot P5 moisture is very low at 20.3%, below the normal range of 0.0% to 100.0%. Sensor
        fault prevents accurate readings. No irrigation is recommended until the sensor is fixed.
    → no action                                          (state=sensor_fault, window 2026-07-01 16:10)

[INFO] P5 · P5: state ok (LLM unavailable: AttributeError)
    → check the dashboard                                (state=ok, older window 2026-07-01 15:40)

[ALERT] P3 · The moisture in P3 is 21.5%, which is below the normal range of 19.9% to 22.0%. It's
        currently dry. No rain is expected in the next 24 hours. Wait for rain before irrigating.
    → no action                                          (state=dry, window 2026-07-01 19:10)

[WARNING] P3 · The moisture in P3 is 21.7%, which is below the normal range of 20.4% to 22.0%. It's
        currently dry. Rain forecast for the next 24 hours is expected to be 10 mm or more. Wait for
        the rain instead of irrigating.
    → no action                                          (state=dry, window 2026-07-01 18:30)
```
S18 breaks at farm time 16:00 (≈ 1 min after the start), P3 becomes dry at ≈ 17:40–20:00 (≈ 1 min 30;
its average is close to 22 %, so it goes dry/ok/dry). Bonus: in the last report the agent used the
forecast and advised to **wait for the rain** (12 mm on P3) instead of irrigating; in the other one it
said "no rain is expected", which is false. The errors in the texts are discussed in Q5.
