import os
from dotenv import load_dotenv

# Load environment variables from .env file
load_dotenv()

# Database Configuration
DB_CONFIG = {
    "host": os.getenv("DB_HOST"),
    "database": os.getenv("DB_NAME"),
    "user": os.getenv("DB_USER"),
    "password": os.getenv("DB_PASSWORD")
}

# Data Files
JOURNAL_FILE = os.getenv("JOURNAL_FILE")
ACCOUNTS_FILE = os.getenv("ACCOUNTS_FILE")