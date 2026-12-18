import asyncio
import lancedb
from lancedb.index import FTS

rows = [
    {"id": i, "vector": [float(i), 0.0], "text": f"hello world {i}"}
    for i in range(15)
]

# --- Part 1: Sync LanceHybridQueryBuilder.limit(0) ---
db = lancedb.connect("memory://")
tbl = db.create_table("docs", rows)
tbl.create_index("text", config=FTS())

# Vector search rejects limit(0):
try:
    tbl.search([0.0, 0.0]).limit(0).to_list()
except ValueError as e:
    print("Sync vector .limit(0) -> ValueError:", e)

# Hybrid search silently falls back to DEFAULT_HYBRID_LIMIT (10):
hybrid_rows = (
    tbl.search(query_type="hybrid")
    .vector([0.0, 0.0])
    .text("hello")
    .limit(0)
    .to_list()
)
print("Sync hybrid .limit(0) -> returned rows:", len(hybrid_rows))  # Expected ValueError, got 10


# --- Part 2: Async AsyncHybridQuery.offset(2).limit(0).explain_plan() ---
async def check_async():
    adb = await lancedb.connect_async("memory://")
    atbl = await adb.create_table("docs", rows)
    await atbl.create_index("text", config=FTS())

    q = atbl.query().nearest_to([0.0, 0.0]).nearest_to_text("hello").offset(2).limit(0)

    # to_list() and analyze_plan() both reject limit(0):
    for name, coro in [("to_list", q.to_list()), ("analyze_plan", q.analyze_plan())]:
        try:
            await coro
        except ValueError as e:
            print(f"Async hybrid .offset(2).limit(0).{name}() -> ValueError:", e)

    # explain_plan() omits _reject_explicit_zero_limit() and succeeds:
    plan = await q.explain_plan()
    print("Async hybrid .offset(2).limit(0).explain_plan() -> SUCCEEDED (first 3 lines):")
    for line in plan.splitlines()[:3]:
        print(" ", line)


asyncio.run(check_async())