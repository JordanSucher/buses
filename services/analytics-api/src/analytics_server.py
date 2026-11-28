from fastapi import FastAPI, HTTPException, Query
import os
import psycopg2
from psycopg2.extras import RealDictCursor
from fastapi.middleware.cors import CORSMiddleware
from datetime import datetime, timedelta

app = FastAPI()

app.add_middleware(
    CORSMiddleware,
    allow_origins=["https://116.203.117.83"],  # Your frontend domain
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)



# Use an environment variable for the connection string or default to a local value.
DATABASE_URL = os.environ["DATABASE_URL"]

def get_db_connection():
    """
    Establish a connection to the PostgreSQL database.
    """
    try:
        conn = psycopg2.connect(DATABASE_URL, cursor_factory=RealDictCursor)
        return conn
    except Exception as e:
        print("Error connecting to the database:", e)
        raise


@app.get("/api/route-metrics")
def get_route_metrics(
    start: str = Query(None, description="Start time in ISO format"),
    end: str = Query(None, description="End time in ISO format")
):
    """
    Query the agg_metrics table and return the aggregated metrics.
    If start/end not provided, defaults to last 24 hours.
    """
    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            # Default to last 24 hours if no parameters provided
            if not start or not end:
                end_time = datetime.now()
                start_time = end_time - timedelta(hours=24)
            else:
                start_time = datetime.fromisoformat(start.replace('Z', '+00:00'))
                end_time = datetime.fromisoformat(end.replace('Z', '+00:00'))

            query = """
                SELECT * FROM agg_metrics 
                WHERE "hour" BETWEEN %s AND %s
                ORDER BY "hour";
            """
            cursor.execute(query, (start_time, end_time))
            rows = cursor.fetchall()
            return rows
    except ValueError as e:
        raise HTTPException(status_code=400, detail=f"Invalid date format: {str(e)}")
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error retrieving data: {str(e)}")
    finally:
        conn.close()

if __name__ == "__main__":
    import uvicorn
    cert_file = "/etc/ssl/certs/nginx.crt"
    key_file = "/etc/ssl/certs/nginx.key"

    uvicorn.run(
        app,
        host="0.0.0.0",
        port=8000,
        ssl_certfile=cert_file,
        ssl_keyfile=key_file
    )


