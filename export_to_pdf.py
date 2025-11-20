import pandas as pd
from crate import client
from fpdf import FPDF
from datetime import datetime

CRATE_SERVER = "http://cratedb:4200"
PDF_OUTPUT_PATH = "/opt/airflow/logs/stock_report.pdf" # Save to the shared logs folder

def fetch_data_from_crate():
    """Fetches all stock data from CrateDB."""
    print("Connecting to CrateDB...")
    with client.connect(CRATE_SERVER) as connection:
        cursor = connection.cursor()
        print("Fetching data from 'stocks' table...")
        cursor.execute("SELECT symbol, price, trade_time FROM stocks ORDER BY trade_time DESC")
        data = cursor.fetchall()
        columns = [col[0] for col in cursor.description]
        print(f"Found {len(data)} rows.")
        return pd.DataFrame(data, columns=columns)

def create_pdf(df):
    """Creates a PDF report from a Pandas DataFrame."""
    if df.empty:
        print("Data is empty, cannot create PDF.")
        return

    print(f"Creating PDF at {PDF_OUTPUT_PATH}...")
    pdf = FPDF()
    pdf.add_page()
    
    # Set title
    pdf.set_font("Arial", "B", 16)
    pdf.cell(0, 10, f"Daily Stock Report - {datetime.now().strftime('%Y-%m-%d')}", 0, 1, "C")
    pdf.ln(10)

    # Set table header
    pdf.set_font("Arial", "B", 10)
    col_widths = [40, 30, 60] # Column widths
    headers = [col.replace("_", " ").title() for col in df.columns]
    for i, header in enumerate(headers):
        pdf.cell(col_widths[i], 10, header, 1, 0, "C")
    pdf.ln()

    # Set table data
    pdf.set_font("Arial", "", 10)
    for index, row in df.iterrows():
        # Convert timestamp to a readable string
        row['trade_time'] = pd.to_datetime(row['trade_time'], unit='ms').strftime('%Y-%m-%d')
        
        pdf.cell(col_widths[0], 10, str(row['symbol']), 1)
        pdf.cell(col_widths[1], 10, str(row['price']), 1)
        pdf.cell(col_widths[2], 10, str(row['trade_time']), 1)
        pdf.ln()

    pdf.output(PDF_OUTPUT_PATH)
    print("PDF successfully created.")

def main():
    try:
        df = fetch_data_from_crate()
        create_pdf(df)
    except Exception as e:
        print(f"Error creating PDF: {e}")
        raise e

if __name__ == "__main__":
    main()