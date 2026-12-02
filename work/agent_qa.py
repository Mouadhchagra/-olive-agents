"""Part C · Question-answering agent: the farmer asks questions about the past readings.

The agent answers with tools that read the Parquet archive written by stream_job.py.
Run:  python agent_qa.py      then type a question, e.g. "Which plot was the driest on 2026-07-01?"
"""
import os
import pandas as pd
from langchain.agents import create_agent
from langchain.tools import tool

MODEL = os.environ.get("LLM_MODEL", "qwen2.5:3b")
OLLAMA_URL = os.environ.get("OLLAMA_URL", "http://ollama:11434")
ARCHIVE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "readings")


def load():
    df = pd.read_parquet(ARCHIVE)                     # folders day=... become a column "day"
    df["day"] = df["day"].astype(str)
    return df


@tool
def daily_moisture(plot_id: str) -> str:
    """Average and minimum soil moisture (%) of one plot, for each day of the archive."""
    df = load()
    d = df[df["plot_id"] == plot_id].groupby("day")["soil_moisture"].agg(["mean", "min"]).round(1)
    return d.to_string() if len(d) else f"no data for {plot_id}"


# Part C: add at least one tool of your choice, for example driest_plots(day):
#         the plots of one day sorted from the driest to the wettest.
# My tools ignore the readings <= 1 %: the semantic rule says they come from a broken
# sensor (S18), and they would make P5 look much drier than it really is.
def valid(df):
    return df[df["soil_moisture"] > 1]


@tool
def driest_plots(day: str) -> str:
    """Rank all the plots of one day (format YYYY-MM-DD) from the driest to the wettest,
    by average soil moisture (%). Use this for questions like 'which plot was the driest on ...'."""
    df = load()
    d = valid(df[df["day"] == day])
    if d.empty:
        return f"no data for {day}. Days in the archive: {sorted(df['day'].unique())}"
    r = d.groupby("plot_id")["soil_moisture"].mean().round(1).sort_values()
    return "average moisture (%), driest first:\n" + r.to_string()


@tool
def hourly_moisture(plot_id: str, day: str) -> str:
    """Average soil moisture (%) of one plot, hour by hour, on one day (format YYYY-MM-DD).
    Use this for questions about how the moisture of a plot changed during a day."""
    df = load()
    d = valid(df[(df["plot_id"] == plot_id) & (df["day"] == day)])
    if d.empty:
        return f"no data for {plot_id} on {day}"
    r = d.groupby(d["ts"].dt.hour)["soil_moisture"].mean().round(1)
    r.index = [f"{h:02d}h" for h in r.index]
    return f"{plot_id} on {day}, average moisture (%) per hour:\n" + r.to_string()


TOOLS = [daily_moisture, driest_plots, hourly_moisture]          # Part C: my 2 tools added
PROMPT = ("You answer the questions of an olive farmer about the soil moisture of his plots (P1 to P6). "
          "Always use the tools to get the numbers; never invent a number. Answer in 1 to 3 short sentences.")


def build_agent(model=None):
    if model is None:
        from langchain_ollama import ChatOllama
        model = ChatOllama(model=MODEL, base_url=OLLAMA_URL, temperature=0)
    return create_agent(model, tools=TOOLS, system_prompt=PROMPT)


if __name__ == "__main__":
    agent = build_agent()
    print("Ask a question (empty line to stop).")
    while (q := input("\nfarmer> ").strip()):
        result = agent.invoke({"messages": [{"role": "user", "content": q}]})
        print("agent>", result["messages"][-1].content)
