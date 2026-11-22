-- Separate "warehouse" database for the lab (Airflow metadata lives in db "airflow").
CREATE USER lab WITH PASSWORD 'lab';
CREATE DATABASE lab OWNER lab;
