# How to explain the mini-project to the teacher (personal guide, do not hand in)

## 1. What is the project about? (30-second pitch)

"An olive farm has 6 plots and 24 soil sensors (4 per plot). Every 10 minutes each sensor
sends its soil moisture. We built a **real-time pipeline**: Kafka carries the readings, Spark
computes per plot and per 10 minutes the average and minimum moisture. Then a **Python rule**
decides the state (ok / dry / wet / sensor_fault). When the state of a plot **changes**, an
**LLM agent** (Qwen running locally with Ollama) explains it to the farmer in simple words and
recommends ONE action. The agent never opens a valve: the farmer decides. A second agent
answers the farmer's questions about the past, using the Parquet archive.
The simulator contains two problems: plot P3 slowly dries out, and sensor S18 breaks (sends 0)."

## 2. Where does each part come from?

| What I wrote | Where I learned it |
|---|---|
| **TODO 1** `withWatermark` + `groupBy(window, plot_id)` + `avg/min/count` | Big Data / Spark Structured Streaming course (not in this folder): event-time windows and watermark. The comments of `stream_job.py` say exactly what to write. |
| **TODO 2** `key` + `value = to_json(struct(...))` | Spark–Kafka sink: Kafka only accepts a `key` and a `value` column. Hint given in the comment. |
| **TODO 3** `classify()` rule in Python | **Course 3 (Performance), "Fewer calls: a rule in Python"**: "anything you could put in an `if` never needs a call". Same idea as `controle_python()` in **Lab 2.2 part 4**, and **TD 1 question 2.4.d / QCM Q6** (check "duration ≥ 8 weeks" with a Python comparison, not with the model). |
| **TODO 4** `@tool get_plot_info` returns JSON | **Course 1 section 4 (Tools)** and **Course 2 "The smallest agent"**: `@tool`, the docstring is what the model reads (principle 8), the result goes back as a `ToolMessage` (text). Practised in **Lab 2.2 part 1** (`temperature(city)`, `population(city)`). |
| **TODO 5** the system prompt | **Course 1 section 2 (Prompting)**: role prompting, the *system* message = "who the model is, what it must and must not do". Positive instructions work better than negative ones. **Principle 7**: "a tool is an intent to act" → the agent never acts on a valve, a human confirms. |
| **TODO 6** question → `agent.invoke` → `structured_response` | **Course 1 principle 1**: "everything the model knows, you put there" (stateless endpoint, so the question carries all the numbers). **Lab 2.2 part 2**: `create_agent(...)` then `agent.invoke({"messages": [...]})`. **Course 1 section 3 + Lab 1a part 4**: structured output with Pydantic + `Literal` (the `level` field can only be info/warning/alert). |
| `PlotReport` with `Literal` (given) | **Lab 1a part 4.1**: "`Literal` restricts the values: the grammar forbids other tokens". **Principle 6**: the schema is part of the prompt. |
| Agent called only when the state changes (given in `main()`, explained in Q3) | **Course 3**: `total time = calls × (read + write)`; family "Fewer calls" (cache). One call ≈ 8 s; ~6 messages per second would never be processed. |
| **Part C** tools `driest_plots`, `hourly_moisture` | Copied the shape of the given `daily_moisture`. **Course 2 "One job per tool"** and the figure "correct tool chosen on first try": 3 tools = 90 % OK, more tools = worse → I kept only 3 tools. Docstrings say WHEN to use the tool (**principle 8**). |
| My tools ignore readings ≤ 1 % | **Course 1 principle 2**: "fix the data before you blame the model". Same rule as `classify()`. |
| **Bonus** rain forecast | The tool `get_rain_forecast` was given; I only added step 2 in the prompt: if dry, check the rain first, if ≥ 10 mm wait. This is the **ReAct loop of Course 2** (observe → plan → act, the model chooses to call a second tool). |
| `create_agent` = the loop model → tools → model | **Course 2 section 3** + **Lab 2.2 part 2**: `create_agent` builds exactly the graph `model` ⇄ `tools` with a conditional edge (`draw_mermaid()` showed it). |
| Fake LLM tests | Same idea as **Lab 2.2 "a critic does not have to be an LLM"**: test the code without the model, deterministic. |

Not used here (but good to name if asked): the multi-agent patterns of Course 2 / TD 1.
Our system is a **sequential pipeline** (Spark → rule → agent): the order is always the same,
nobody decides "what comes next" — so no supervisor is needed (Course 3: "a supervisor over a
fixed sequence is a pipeline with a bill").

## 3. Explain each TODO in one or two sentences (what to say at the demo)

- **TODO 1** — "I put a watermark of 10 minutes on the event time, then I group by a
  10-minute window and the plot. For each group I compute the average (rounded), the minimum
  and the number of readings. The minimum is important: it shows a broken sensor even if the
  average looks normal."
- **TODO 2** — "Kafka needs a key and a value. The key is the plot, so all the messages of one
  plot go to the same partition, in order. The value is the result as JSON."
- **TODO 3** — "If one sensor of the plot sends ≤ 1 %, it is broken. Otherwise I compare the
  average with the normal range of the plot from `plots.json`: below → dry, above → wet."
  Order matters: the fault test is first, otherwise a broken sensor would look like a dry plot.
- **TODO 4** — "The tool reads the semantic layer and returns it as JSON text, because what
  goes back to the model is a message, so text."
- **TODO 5** — "The system prompt gives the role, the reader, the steps (call `get_plot_info`
  first), the format (numbers, ONE action), and the safety rule (never a valve)."
- **TODO 6** — "The model has no memory, so my question contains everything: plot, window,
  average, minimum, number of readings and the state from the rule. `create_agent` with
  `ToolStrategy(PlotReport)` forces the answer into a Pydantic object, I read it in
  `result["structured_response"]` and convert it to a dict."

## 4. Questions the teacher may ask (and short answers)

- *Who decides the state, the LLM or you?* → The Python rule. The LLM only explains. (Q2)
- *What does the agent do in the loop?* → Model asks `get_plot_info` → our code runs it →
  result goes back → model writes the `PlotReport`. 2 or 3 model calls per report.
- *Why `temperature=0`?* → Course 1: "temperature 0 for anything a program will parse".
- *Why does the first `plot-status` message take ~20 s?* → The window is sent only when the
  watermark passes its end (+10 min of farm time), plus the 10 s trigger.
- *What happens if Ollama is down?* → `main()` catches the exception and sends a report
  with the rule only ("LLM unavailable"): the alert still reaches the farmer.
- *Why `key=plot_id` in Kafka?* → Same key → same partition → messages of one plot in order.
- *Why is P5's average wrong?* → S18 = 0 pulls it to ≈ 20.3 %. Fix: average only readings
  > 1 % (Q4).

## 5. Commands for the demo (5 min)

```
docker compose up -d --build
docker compose exec ollama ollama pull qwen2.5:3b          # once
(create the 3 topics, see the subject section 3)
T1: docker compose exec python python simulator.py
T2: docker compose exec spark /opt/spark/bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 /opt/work/stream_job.py
T3: docker compose exec python python agent_monitor.py      # wait ~1 min: S18, ~1 min 30: P3
tests: docker compose exec -e FAKE_LLM=1 python python tests/test_scenarios.py
Q&A:   docker compose exec -it python python agent_qa.py
```
