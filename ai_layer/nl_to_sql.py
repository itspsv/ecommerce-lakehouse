import os
import re
from dotenv import load_dotenv
from sqlalchemy import create_engine, text
from langchain_ollama import OllamaLLM
from langchain_core.prompts import PromptTemplate

load_dotenv()

# ── Snowflake Connection ───────────────────────────────────
def get_snowflake_engine():
    from urllib.parse import quote_plus
    
    user = os.getenv("SNOWFLAKE_USER")
    password = quote_plus(os.getenv("SNOWFLAKE_PASSWORD"))
    account = os.getenv("SNOWFLAKE_ACCOUNT")
    database = os.getenv("SNOWFLAKE_DATABASE")
    warehouse = os.getenv("SNOWFLAKE_WAREHOUSE")
    role = os.getenv("SNOWFLAKE_ROLE")

    connection_string = (
        f"snowflake://{user}:{password}@{account}/"
        f"{database}/MARTS"
        f"?warehouse={warehouse}&role={role}"
    )
    return create_engine(connection_string)

# ── Table Schema Context ───────────────────────────────────
SCHEMA_CONTEXT = """
You are an expert SQL analyst. Generate only a single valid 
Snowflake SQL query based on the user question.
Return ONLY the SQL query, nothing else. No explanations, 
no markdown, no backticks.

Available tables in schema MARTS:

1. DIM_CUSTOMERS
   - user_id: number
   - username: string
   - email: string
   - city: string
   - recency_days: number (days since last order)
   - frequency: number (total orders)
   - monetary: number (total spent)
   - r_score: number (recency score 1-5)
   - f_score: number (frequency score 1-5)
   - m_score: number (monetary score 1-5)
   - rfm_score: number (total RFM score)
   - customer_segment: string (Champions, Loyal Customers, 
     Potential Loyalists, At Risk, Lost)
   - value_tier: string (High Value, Mid Value, Low Value)
   - total_spent: number

2. FCT_DAILY_REVENUE
   - order_year: number
   - order_month: number
   - order_day: number
   - order_date: date
   - total_revenue: number
   - total_orders: number
   - avg_order_value: number
   - unique_customers: number
   - revenue_per_order: number

3. FCT_PRODUCT_PERFORMANCE
   - product_id: number
   - title: string
   - category: string
   - total_quantity_sold: number
   - total_revenue: number
   - order_count: number
   - avg_price: number
   - revenue_per_unit: number
   - revenue_rank: number (1 = highest revenue)
   - category_rank: number (rank within category)

User question: {question}

SQL query:
"""

# ── Generate SQL ───────────────────────────────────────────
def generate_sql(question: str) -> str:
    llm = OllamaLLM(model="qwen2.5-coder:7b", temperature=0)
    prompt = PromptTemplate(
        template=SCHEMA_CONTEXT,
        input_variables=["question"]
    )
    chain = prompt | llm
    sql = chain.invoke({"question": question})

    # Clean up response
    sql = sql.strip()
    sql = re.sub(r'```sql', '', sql)
    sql = re.sub(r'```', '', sql)
    sql = sql.strip()
    return sql

# ── Execute SQL ────────────────────────────────────────────
def execute_sql(sql: str):
    engine = get_snowflake_engine()
    with engine.connect() as conn:
        result = conn.execute(text(sql))
        columns = list(result.keys())
        rows = result.fetchall()
    return columns, rows

# ── Format Results ─────────────────────────────────────────
def format_results(columns, rows):
    if not rows:
        return "No results found."

    # Header
    col_widths = [max(len(str(col)),
        max(len(str(row[i])) for row in rows))
        for i, col in enumerate(columns)]

    header = " | ".join(
        str(col).ljust(col_widths[i])
        for i, col in enumerate(columns)
    )
    separator = "-+-".join("-" * w for w in col_widths)

    rows_formatted = []
    for row in rows:
        rows_formatted.append(" | ".join(
            str(val).ljust(col_widths[i])
            for i, val in enumerate(row)
        ))

    return "\n".join([header, separator] + rows_formatted)

# ── Main Loop ──────────────────────────────────────────────
def main():
    print("=" * 60)
    print("🤖 E-commerce Data Assistant")
    print("Ask questions about your data in plain English!")
    print("Type 'exit' to quit")
    print("=" * 60)

    while True:
        print()
        question = input("Your question: ").strip()

        if question.lower() in ["exit", "quit", "bye"]:
            print("Goodbye!")
            break

        if not question:
            continue

        print("\n🔄 Generating SQL...")
        sql = generate_sql(question)
        print(f"\n📝 Generated SQL:\n{sql}")

        print("\n⚡ Executing query...")
        try:
            columns, rows = execute_sql(sql)
            print(f"\n📊 Results ({len(rows)} rows):")
            print(format_results(columns, rows))
        except Exception as e:
            print(f"\n❌ Error executing query: {e}")
            print("Try rephrasing your question.")

if __name__ == "__main__":
    main()