import os
import pandas as pd
import numpy as np
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from sklearn.ensemble import IsolationForest
from sklearn.preprocessing import StandardScaler
from sqlalchemy import create_engine, text
from urllib.parse import quote_plus
from dotenv import load_dotenv
from pathlib import Path

load_dotenv(dotenv_path=Path('/Users/pranav/Desktop/ecom-lakehouse/.env'))

# ── Snowflake Connection ───────────────────────────────────
def get_snowflake_engine():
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

# ── Fetch Data ─────────────────────────────────────────────
def fetch_revenue_data():
    print("📥 Fetching revenue data from Snowflake...")
    engine = get_snowflake_engine()

    query = """
        SELECT
            order_date,
            total_revenue,
            total_orders,
            avg_order_value,
            unique_customers,
            revenue_per_order
        FROM FCT_DAILY_REVENUE
        ORDER BY order_date
    """

    with engine.connect() as conn:
        df = pd.read_sql(text(query), conn)

    print(f"✅ Fetched {len(df)} days of revenue data")
    return df

# ── Train Anomaly Detection Model ──────────────────────────
def detect_anomalies(df):
    print("\n🔄 Training anomaly detection model...")

    # Features for anomaly detection
    features = [
        'total_revenue',
        'total_orders',
        'avg_order_value',
        'unique_customers',
        'revenue_per_order'
    ]

    X = df[features].fillna(0)

    # Normalize features
    scaler = StandardScaler()
    X_scaled = scaler.fit_transform(X)

    # Train Isolation Forest
    model = IsolationForest(
        contamination=0.1,  # Expect 10% anomalies
        random_state=42,
        n_estimators=100
    )
    df['anomaly'] = model.fit_predict(X_scaled)
    df['anomaly_score'] = model.score_samples(X_scaled)

    # -1 = anomaly, 1 = normal
    df['is_anomaly'] = df['anomaly'] == -1

    print(f"✅ Model trained on {len(df)} data points")
    return df

# ── Print Alerts ───────────────────────────────────────────
def print_alerts(df):
    anomalies = df[df['is_anomaly'] == True].copy()

    print("\n" + "="*60)
    print("🚨 ANOMALY DETECTION REPORT")
    print("="*60)

    if anomalies.empty:
        print("✅ No anomalies detected — pipeline looks healthy!")
        return

    print(f"\n⚠️  Found {len(anomalies)} anomalous days:\n")

    for _, row in anomalies.iterrows():
        print(f"📅 Date: {row['order_date']}")
        print(f"   Revenue:        ${row['total_revenue']:,.2f}")
        print(f"   Orders:         {row['total_orders']}")
        print(f"   Avg Order Value:${row['avg_order_value']:,.2f}")
        print(f"   Anomaly Score:  {row['anomaly_score']:.4f}")
        print(f"   (Lower score = more anomalous)")
        print()

# ── Plot Results ───────────────────────────────────────────
def plot_anomalies(df):
    print("📊 Generating anomaly chart...")

    fig, axes = plt.subplots(2, 1, figsize=(12, 8))

    # Plot 1 — Revenue with anomalies highlighted
    normal = df[df['is_anomaly'] == False]
    anomalies = df[df['is_anomaly'] == True]

    axes[0].plot(
        pd.to_datetime(normal['order_date']),
        normal['total_revenue'],
        'b-o', markersize=4, label='Normal', linewidth=1
    )
    axes[0].scatter(
        pd.to_datetime(anomalies['order_date']),
        anomalies['total_revenue'],
        color='red', s=100, zorder=5,
        label='Anomaly', marker='X'
    )
    axes[0].set_title('Daily Revenue — Anomaly Detection')
    axes[0].set_xlabel('Date')
    axes[0].set_ylabel('Revenue ($)')
    axes[0].legend()
    axes[0].tick_params(axis='x', rotation=45)

    # Plot 2 — Anomaly scores
    axes[1].bar(
        range(len(df)),
        df['anomaly_score'],
        color=['red' if x else 'steelblue'
               for x in df['is_anomaly']],
        alpha=0.7
    )
    axes[1].set_title('Anomaly Scores (Red = Anomalous)')
    axes[1].set_xlabel('Day Index')
    axes[1].set_ylabel('Anomaly Score')
    axes[1].axhline(y=df['anomaly_score'].mean(),
                    color='orange', linestyle='--',
                    label='Mean Score')
    axes[1].legend()

    plt.tight_layout()

    # Save chart
    output_path = '/Users/pranav/Desktop/ecom-lakehouse/ai_layer/anomaly_report.png'
    plt.savefig(output_path, dpi=150, bbox_inches='tight')
    print(f"✅ Chart saved to: {output_path}")
    plt.close()

# ── Summary Stats ──────────────────────────────────────────
def print_summary(df):
    print("\n" + "="*60)
    print("📈 PIPELINE HEALTH SUMMARY")
    print("="*60)
    print(f"Total days analyzed:    {len(df)}")
    print(f"Anomalous days:         {df['is_anomaly'].sum()}")
    print(f"Normal days:            {(~df['is_anomaly']).sum()}")
    print(f"Anomaly rate:           {df['is_anomaly'].mean()*100:.1f}%")
    print(f"\nRevenue Statistics:")
    print(f"  Average daily revenue: ${df['total_revenue'].mean():,.2f}")
    print(f"  Max daily revenue:     ${df['total_revenue'].max():,.2f}")
    print(f"  Min daily revenue:     ${df['total_revenue'].min():,.2f}")
    print(f"  Std deviation:         ${df['total_revenue'].std():,.2f}")

# ── Main ───────────────────────────────────────────────────
def main():
    print("="*60)
    print("🔍 E-commerce Pipeline Anomaly Detector")
    print("="*60)

    df = fetch_revenue_data()
    df = detect_anomalies(df)
    print_alerts(df)
    print_summary(df)
    plot_anomalies(df)

    print("\n🎉 Anomaly detection complete!")

if __name__ == "__main__":
    main()