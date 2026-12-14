import os

from pymongo import MongoClient

DB_DSN = os.getenv("MONGODB_DSN")

# MongoDB クライアント。DSN が未設定でも localhost へフォールバックする
#（main.py と同等の挙動を保つため、インスタンス化は無条件に行う）。
# 実際の接続は最初の操作まで遅延される。
client_db = MongoClient(DB_DSN)
