import os
from flask import Flask, request, render_template_string, Response
import webbrowser
import collections
import datetime
import time
from io import StringIO
import csv
from pyspark.sql.utils import AnalysisException, ParseException

# Import custom functions and parameters
from sparksession import create_spark_session
from common_env_parameter import (
    POSTGRES_JAR_PATH, ICEBERG_JAR_PATH, AVAILABLE_CATALOGS
)

# --- Configuration ---
CONFIG = {
    "app_name": "IcebergWebQuery",
    "postgres_jar_path": POSTGRES_JAR_PATH,
    "iceberg_jar_path": ICEBERG_JAR_PATH,
    "available_catalogs": AVAILABLE_CATALOGS,
}

# --- Global Query Log ---
# Use a deque to automatically keep only the last 100 log entries.
# We use appendleft to add new items, so it's always sorted with newest first.
query_log = collections.deque(maxlen=100)

# --- HTML Templates ---
# For simplicity, we embed the HTML directly in the Python script.

HTML_TEMPLATE = """
<!doctype html>
<html lang="en">
<head>
    <meta charset="utf-8">
    <meta name="viewport" content="width=device-width, initial-scale=1">
    <title>Iceberg Query Tool</title>
    <style>
        body { font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, "Helvetica Neue", Arial, sans-serif; margin: 0; background-color: #f8f9fa; color: #212529; }
        .container { display: flex; height: 100vh; max-height: 100vh; }
        .sidebar { flex: 1; background-color: #343a40; color: #f8f9fa; padding: 1.5em; border-right: 1px solid #dee2e6; display: flex; flex-direction: column; max-height: 100vh; }
        .main-content { flex: 4; padding: 2em; overflow-y: auto; }
        h1 { color: #0d6efd; margin-top: 0; }
        h2 { color: #343a40; border-bottom: 2px solid #ccc; padding-bottom: 0.5em; }
        .sidebar h2 { color: #f8f9fa; border-bottom: 1px solid #495057; }
        .sidebar-header { padding-bottom: 1em; }
        textarea { width: 100%; min-height: 150px; border: 1px solid #ccc; border-radius: 4px; padding: 10px; font-family: monospace; }

        /* --- SQL Editor with Syntax Highlighting --- */
        .sql-editor-container {
            position: relative;
            font-family: monospace;
            font-size: 1em;
        }
        .sql-editor-container > textarea, .sql-editor-container > pre {
            margin: 0;
            padding: 10px;
            min-height: 150px;
            width: 100%;
            box-sizing: border-box; /* Ensures padding is included in width */
            border: 1px solid #ccc;
            border-radius: 4px;
            white-space: pre-wrap;
            word-wrap: break-word;
        }
        #query-box { position: relative; z-index: 2; background: transparent; color: transparent; caret-color: #333; }
        #highlighting-area { position: absolute; top: 0; left: 0; z-index: 1; pointer-events: none; color: #333; }
        .sql-keyword { color: blue; font-weight: bold; }

        /* Modern Button & Form Control Styles */
        input[type=submit] { 
            background-color: #007bff; color: white; padding: 10px 20px; border: none; 
            border-radius: 5px; cursor: pointer; font-size: 16px; font-weight: 500;
            transition: background-color 0.2s ease-in-out, box-shadow 0.2s ease-in-out;
            box-shadow: 0 1px 3px rgba(0,0,0,0.1);
        }
        input[type=submit]:hover { background-color: #0056b3; box-shadow: 0 2px 5px rgba(0,0,0,0.15); }
        
        .error { color: #d9534f; background-color: #f2dede; border: 1px solid #ebccd1; padding: 15px; border-radius: 4px; margin-top: 20px; }
        .form-controls { display: flex; align-items: center; gap: 15px; margin-top: 1em; }
        .form-controls label { font-weight: bold; }
        select { padding: 8px 12px; border-radius: 5px; border: 1px solid #ced4da; background-color: #fff; font-size: 14px; }

        .results-container {
            max-height: 450px; /* Approx. height for 10 rows + header */
            overflow-y: auto;
            border: 1px solid #ddd;
            margin-top: 20px;
        }
        table { border-collapse: collapse; width: 100%; margin-top: 20px; box-shadow: 0 2px 3px rgba(0,0,0,0.1); }
        th, td { border: 1px solid #ddd; padding: 8px; text-align: left; }
        th { background-color: #0d6efd; color: white; }
        tr:nth-child(even) { background-color: #f2f2f2; }
        
        /* Catalog Explorer Box */
        .catalog-box {
            flex-grow: 1;
            border: 1px solid #495057;
            border-radius: 5px;
            padding: 10px;
            overflow-y: auto;
            background-color: #2c3034;
        }
        .catalog-box::-webkit-scrollbar { width: 8px; }
        .catalog-box::-webkit-scrollbar-thumb { background-color: #6c757d; border-radius: 4px; }
        .catalog-box::-webkit-scrollbar-track { background-color: #343a40; }

        /* Tree View Styles */
        .tree { list-style-type: none; padding-left: 0; }
        .tree-item.schema { font-size: 1.1em; color: #adb5bd; }
        .tree-item.table { font-weight: bold; color: #dee2e6; }
        .tree-item.column { color: #ced4da; }
        .nested { list-style-type: none; display: none; padding-left: 20px; }
        .tree-item::before { content: '+ '; font-family: monospace; color: #8a929a; }
        .tree-item.expanded::before { content: '- '; font-family: monospace; color: #8a929a; }
        .tree-item.column::before { content: '• '; color: #6c757d; } /* Keep bullet for columns */
        .tree-item { cursor: pointer; user-select: none; padding: 5px; border-radius: 4px; display: block; transition: background-color 0.2s ease; }
        .tree-item:hover { background-color: #495057; }

    </style>
</head>
<body>
    <div class="container">
        <div class="sidebar">
            <div class="sidebar-header">
                <h2>Catalog Explorer</h2>
                <form method="get" action="/">
                    <select name="catalog" onchange="this.form.submit()" style="width: 100%; border-color: #6c757d; background-color: #495057; color: #fff;">
                        {% for cat in available_catalogs %}
                            <option value="{{ cat }}" {% if cat == selected_catalog %}selected{% endif %}>{{ cat }}</option>
                        {% endfor %}
                    </select>
                </form>
            </div>
            <div class="catalog-box">
                {% if catalog_metadata %}
                    <ul class="tree">
                        {% for schema, tables in catalog_metadata.items() %}
                            <li>
                                <span class="tree-item schema">{{ schema }}</span>
                                <ul class="nested">
                                    {% for table, columns in tables.items() %}
                                        <li>
                                            <span class="tree-item table" data-full-name="{{ selected_catalog }}.{{ schema }}.{{ table }}">{{ table }}</span>
                                            <ul class="nested">
                                                {% for column in columns %}
                                                    <li><span class="tree-item column" data-column-name="{{ column }}">{{ column }}</span></li>
                                                {% endfor %}
                                            </ul>
                                        </li>
                                    {% endfor %}
                                </ul>
                            </li>
                        {% endfor %}
                    </ul>
                {% else %}
                    <p style="padding: 10px;">No schemas or tables found.</p>
                {% endif %}
            </div>
        </div>
        <div class="main-content">
            <h1>Iceberg Query Tool</h1>
            <p>Enter a SQL query below, or use the Catalog Explorer to build your query.</p>
            <form method="post">
                <div class="sql-editor-container">
                    <textarea id="query-box" name="query" placeholder="SELECT * FROM {{ selected_catalog }}.default.sales" spellcheck="false" oninput="updateHighlighting()" onscroll="syncScroll()">{{ query }}</textarea>
                    <pre id="highlighting-area" aria-hidden="true"><code>{{ query }}</code></pre>
                </div>
                <div class="form-controls">
                    <input type="submit" value="Run Query">
                    <label for="limit-select">Limit Rows:</label>
                    <select name="limit" id="limit-select">
                        <option value="100" {% if limit == 100 %}selected{% endif %}>100</option>
                        <option value="500" {% if limit == 500 %}selected{% endif %}>500</option>
                        <option value="1000" {% if limit == 1000 %}selected{% endif %}>1000</option>
                        <option value="10000" {% if limit == 10000 %}selected{% endif %}>10000</option>
                    </select>
                </div>
            </form>

            {% if error %}
                <div class="error"> <h3>An error occurred:</h3> <pre>{{ error }}</pre> </div>
            {% endif %}
            {% if results %}
                <div style="display: flex; justify-content: space-between; align-items: center;">
                    <h2>Results (showing up to {{ limit }} rows)</h2>
                    <form action="/export" method="post">
                        <input type="hidden" name="query" value="{{ query }}">
                        <input type="submit" value="Export Full Results to CSV" style="background-color: #28a745; font-size: 14px; padding: 8px 15px;">
                    </form>
                </div>
                <div class="results-container">
                    <table >
                        <thead style="position: sticky; top: 0; background-color: #0d6efd;">
                            <tr>
                                {% for header in headers %}
                                    <th>{{ header }}</th>
                                {% endfor %}
                            </tr>
                        </thead>
                        <tbody>
                            {% for row in results %}
                            <tr>
                                {% for cell in row %}
                                    <td>{{ cell }}</td>
                                {% endfor %}
                            </tr>
                            {% endfor %}
                        </tbody>
                    </table>
                </div>
            {% endif %}

            {% if query_log %}
                <h2 style="margin-top: 40px;">Query History</h2>
                <table>
                    <thead>
                        <tr>
                            <th>Timestamp</th>
                            <th>Query</th>
                            <th>Execution Time</th>
                            <th>Status</th>
                        </tr>
                    </thead>
                    <tbody>
                        {% for log_entry in query_log %}
                        <tr>
                            <td>{{ log_entry.timestamp }}</td>
                            <td><pre style="white-space: pre-wrap; word-break: break-all;">{{ log_entry.query }}</pre></td>
                            <td>{{ log_entry.execution_time }}</td>
                            <td style="color: {{ 'green' if log_entry.status == 'Success' else 'red' }};">{{ log_entry.status }}</td>
                        </tr>
                        {% endfor %}
                    </tbody>
                </table>
            {% endif %}
        </div>
    </div>

    <script>
        const sqlKeywords = [
            'SELECT', 'FROM', 'WHERE', 'LIMIT', 'JOIN', 'LEFT', 'RIGHT', 'INNER', 'OUTER',
            'ON', 'GROUP', 'BY', 'ORDER', 'ASC', 'DESC', 'HAVING', 'AS', 'CASE', 'WHEN',
            'THEN', 'ELSE', 'END', 'DISTINCT', 'UNION', 'ALL', 'WITH', 'CREATE', 'TABLE',
            'INSERT', 'INTO', 'VALUES', 'UPDATE', 'SET', 'DELETE', 'TRUNCATE', 'DROP',
            'ALTER', 'AND', 'OR', 'NOT', 'IN', 'LIKE', 'BETWEEN', 'IS', 'NULL', 'COUNT', 
            'SUM', 'AVG', 'MIN', 'MAX', 'CAST', 'COALESCE'
        ];
        const keywordRegex = new RegExp(`\\b(${sqlKeywords.join('|')})\\b`, 'gi');

        function highlightSQL(text) {
            // Escape HTML special characters to prevent XSS
            let highlightedText = text.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
            // Wrap keywords in a span with the .sql-keyword class
            return highlightedText.replace(keywordRegex, '<span class="sql-keyword">$1</span>');
        }

        function updateHighlighting() {
            const queryBox = document.getElementById('query-box');
            const highlightingArea = document.getElementById('highlighting-area');
            const text = queryBox.value;
            highlightingArea.innerHTML = highlightSQL(text) + '<br>'; // Add trailing break to match height
        }

        function syncScroll() {
            const queryBox = document.getElementById('query-box');
            const highlightingArea = document.getElementById('highlighting-area');
            highlightingArea.scrollTop = queryBox.scrollTop;
            highlightingArea.scrollLeft = queryBox.scrollLeft;
        }

        document.addEventListener('DOMContentLoaded', function() {
            const queryBox = document.getElementById('query-box');

            function insertAtCursor(field, textToInsert) {
                const startPos = field.selectionStart;
                const endPos = field.selectionEnd;
                field.value = field.value.substring(0, startPos) + textToInsert + field.value.substring(endPos);
                const newCursorPos = startPos + textToInsert.length;
                field.focus();
                field.setSelectionRange(newCursorPos, newCursorPos);
                updateHighlighting(); // Update highlighting after inserting text
            }

            document.querySelectorAll('.tree-item').forEach(function(item) {
                item.addEventListener('click', function(e) {
                    // Prevent event bubbling to parent tree items
                    e.stopPropagation();

                    // Handle text insertion for tables and columns
                    if (this.classList.contains('table')) {
                        insertAtCursor(queryBox, this.dataset.fullName + ' ');
                    } else if (this.classList.contains('column')) {
                        insertAtCursor(queryBox, this.dataset.columnName + ', ');
                        return; // Columns are leaf nodes, don't expand/collapse
                    }

                    // Toggle expansion for schemas and tables
                    this.classList.toggle('expanded');
                    const nestedList = this.nextElementSibling;
                    if (nestedList && nestedList.classList.contains('nested')) {
                        if (nestedList.style.display === "block") {
                            nestedList.style.display = "none";
                        } else {
                            nestedList.style.display = "block";
                        }
                    }
                });
            });

            // Initial highlighting on page load
            updateHighlighting();
        });
    </script>
</body>
</html>
"""

# --- Flask Application ---

print("Initializing Spark session... This may take a moment.")
# We need to pass all catalogs to the session builder
spark_config = CONFIG.copy()
spark_config["iceberg_catalog"] = CONFIG["available_catalogs"]
spark = create_spark_session(spark_config)
print("Spark session created successfully.")

app = Flask(__name__)

def get_catalog_metadata(spark, catalog_name):
    """
    Fetches schemas, tables, and columns from the Iceberg catalog.
    """
    metadata = {}
    try:
        schemas_df = spark.sql(f"SHOW SCHEMAS IN {catalog_name}")
        schemas = [row['namespace'] for row in schemas_df.collect()]
        
        for schema in schemas:
            metadata[schema] = {} # Changed from list to dict
            tables_df = spark.sql(f"SHOW TABLES IN {catalog_name}.{schema}")
            tables = [row['tableName'] for row in tables_df.collect()]
            
            for table in tables:
                full_table_name = f"{catalog_name}.{schema}.{table}"
                columns = spark.table(full_table_name).columns
                metadata[schema][table] = columns # Store columns per table
    except Exception as e:
        print(f"Could not fetch catalog metadata: {e}")
        # Return an empty dict but don't crash the app
    return metadata

@app.route("/", methods=["GET", "POST"])
def index():
    query = ""
    results = None
    headers = None
    error = None
    limit = 100 # Default limit

    # Determine the selected catalog from the query parameter, or default to the first one
    selected_catalog = request.args.get('catalog', CONFIG['available_catalogs'][0])
    
    # Fetch catalog metadata for the sidebar on every request
    catalog_metadata = get_catalog_metadata(spark, selected_catalog)

    if request.method == "POST":
        query = request.form.get("query", "")
        limit = int(request.form.get("limit", 100)) # Get limit from form, default to 100
        if query:
            start_time = time.monotonic()
            timestamp = datetime.datetime.now()
            status = "Success"

            try:
                print(f"Executing query: {query}")
                # We limit results to 100 to prevent the browser from crashing on large queries
                df = spark.sql(query).limit(limit)
                headers = df.columns
                results = [list(row) for row in df.collect()]
                print(f"Query successful. Found {len(results)} rows.")    
            except (AnalysisException, ParseException) as e:
                error = str(e)
                status = "Failure"
                print(f"Query failed: {error}")
            finally:
                execution_time = time.monotonic() - start_time
                # Prepend to the deque to show newest queries first
                query_log.appendleft({
                    "query": query, "timestamp": timestamp.strftime("%Y-%m-%d %H:%M:%S"),
                    "execution_time": f"{execution_time:.4f}s", "status": status
                })

    return render_template_string(HTML_TEMPLATE, 
                                  query=query, 
                                  results=results, 
                                  headers=headers, 
                                  error=error,
                                  available_catalogs=CONFIG['available_catalogs'],
                                  catalog_metadata=catalog_metadata,
                                  selected_catalog=selected_catalog,
                                  query_log=query_log,
                                  limit=limit)

@app.route("/export", methods=["POST"])
def export():
    """
    Handles the request to export query results to a CSV file.
    """
    query = request.form.get("query", "")
    if not query:
        return "No query provided for export.", 400

    try:
        print(f"Exporting full results for query: {query}")
        # Execute the query WITHOUT the limit to get all data
        df = spark.sql(query)
        
        # Collect data to the driver. Be cautious with very large datasets.
        headers = df.columns
        data = df.collect()

        # Use StringIO to build the CSV in memory
        si = StringIO()
        writer = csv.writer(si)
        writer.writerow(headers)
        writer.writerows(data)
        
        output = si.getvalue()
        
        return Response(output, mimetype="text/csv",
                        headers={"Content-Disposition": "attachment;filename=query_results.csv"})
    except Exception as e:
        return f"An error occurred during export: {str(e)}", 500

if __name__ == "__main__":
    # Define host and port for consistency
    host = "127.0.0.1"
    port = 5001
    url = f"http://{host}:{port}"

    print(f"Starting Flask web server at {url}")

    # Open the URL in a new browser tab for convenience.
    webbrowser.open_new_tab(url)

    # Run the Flask app.
    # Using host='0.0.0.0' makes the server accessible from other devices on the same network.
    app.run(host="0.0.0.0", port=port, debug=True)