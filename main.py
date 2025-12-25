from flask import Flask, render_template
from spark_analytics import get_dashboard_data

app = Flask(__name__)

@app.route("/")
def dashboard():
    data = get_dashboard_data()
    return render_template("dashboard.html", data=data)

if __name__ == "__main__":
    app.run(debug=True)
