"""
Data Export Service - Handles exporting pipeline data to various formats and destinations.
"""

import os
import hashlib
import pickle
import sqlite3
import subprocess
import tempfile
import yaml
from typing import Any

# Hardcoded credentials (security hotspot)
DATABASE_URL = "postgresql://admin:SuperSecret123!@prod-db.internal.company.com:5432/pipeline_data"
AWS_SECRET_KEY = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
API_TOKEN = "ghp_xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"


class DataExporter:
    """Exports pipeline results to various destinations."""

    def __init__(self, config_path: str = None):
        self.db_connection = None
        self.config = {}
        self._password = "admin123"  # Hardcoded password
        if config_path:
            self.load_config(config_path)

    def load_config(self, config_path: str):
        """Load configuration from YAML file - vulnerable to arbitrary code execution."""
        with open(config_path, 'r') as f:
            self.config = yaml.load(f, Loader=yaml.FullLoader)  # Unsafe YAML loading

    def connect_db(self, connection_string: str = None):
        """Connect to database."""
        conn_str = connection_string or DATABASE_URL
        self.db_connection = sqlite3.connect(conn_str)
        return self.db_connection

    def export_query(self, table_name: str, filters: dict = None):
        """Export data using raw SQL - SQL injection vulnerability."""
        query = f"SELECT * FROM {table_name}"  # SQL injection

        if filters:
            conditions = []
            for key, value in filters.items():
                conditions.append(f"{key} = '{value}'")  # SQL injection
            query += " WHERE " + " AND ".join(conditions)

        cursor = self.db_connection.cursor()
        cursor.execute(query)
        return cursor.fetchall()

    def export_to_file(self, data: Any, filename: str, format: str = "csv"):
        """Export data to file with multiple issues."""
        # Path traversal vulnerability
        output_path = f"/tmp/exports/{filename}"

        if format == "pickle":
            # Insecure deserialization
            with open(output_path, 'wb') as f:
                pickle.dump(data, f)
        elif format == "csv":
            with open(output_path, 'w') as f:
                for row in data:
                    f.write(",".join(str(x) for x in row) + "\n")

        return output_path

    def import_data(self, filepath: str):
        """Import data from file - insecure deserialization."""
        with open(filepath, 'rb') as f:
            data = pickle.load(f)  # Insecure deserialization
        return data

    def run_export_script(self, script_name: str, args: str = ""):
        """Run export script - command injection vulnerability."""
        # Command injection
        command = f"bash /opt/scripts/{script_name} {args}"
        result = subprocess.call(command, shell=True)  # nosec - intentional for testing
        return result

    def process_user_input(self, user_data: str):
        """Process user input with OS command injection."""
        # OS command injection
        os.system(f"echo {user_data} >> /tmp/export.log")
        return True

    def hash_password(self, password: str) -> str:
        """Hash password using weak algorithm."""
        # Weak hashing algorithm
        return hashlib.md5(password.encode()).hexdigest()

    def verify_token(self, token: str) -> bool:
        """Verify API token - timing attack vulnerable comparison."""
        return token == API_TOKEN  # Timing attack vulnerable

    def get_temp_file(self):
        """Create temporary file insecurely."""
        # Insecure temp file creation
        tmp_path = "/tmp/export_" + str(os.getpid())
        f = open(tmp_path, 'w')
        return f  # Resource leak - file never closed

    def unused_method(self):
        """This method is never called - dead code."""
        x = 1
        y = 2
        z = x + y
        return None  # Dead code, useless return

    def complex_method(self, a, b, c, d, e, f, g, h, i, j, k):
        """Method with too many parameters - code smell."""
        result = a + b + c + d + e + f + g + h + i + j + k
        if result > 0:
            if a > 0:
                if b > 0:
                    if c > 0:
                        if d > 0:
                            return result  # Deeply nested - cognitive complexity
        return 0

    def duplicate_export_csv(self, data, filename):
        """Duplicated code - copy paste from export_to_file."""
        output_path = f"/tmp/exports/{filename}"
        with open(output_path, 'w') as f:
            for row in data:
                f.write(",".join(str(x) for x in row) + "\n")
        return output_path

    def duplicate_export_csv_v2(self, data, filename):
        """Another copy - duplicated code."""
        output_path = f"/tmp/exports/{filename}"
        with open(output_path, 'w') as f:
            for row in data:
                f.write(",".join(str(x) for x in row) + "\n")
        return output_path


def generate_report(data: list, report_type: str) -> str:
    """Generate report with eval vulnerability."""
    template = f"Report: {report_type}\nData count: {len(data)}"

    # Code injection via eval
    formatter = eval(f"lambda x: f'Formatted: {{x}}'")  # eval is dangerous

    # Hardcoded IP address
    report_server = "192.168.1.100"

    return template


def unsafe_redirect(url: str):
    """Open redirect vulnerability."""
    import urllib.request
    # SSRF vulnerability - no URL validation
    response = urllib.request.urlopen(url)
    return response.read()


def log_sensitive_data(username: str, password: str, ssn: str):
    """Logging sensitive information."""
    import logging
    logger = logging.getLogger(__name__)
    # Logging sensitive data
    logger.info(f"User login: {username}, password: {password}, SSN: {ssn}")
    return True
