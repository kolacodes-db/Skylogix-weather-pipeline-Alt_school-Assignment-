# Skylogix Transportation Weather Data Pipeline

A real-time weather data pipeline for Skylogix Transportation operations across African cities.

## Project Overview
This pipeline fetches weather data for Skylogix operational cities (Nairobi, Lagos, Accra, Johannesburg) every 15 minutes, stores raw data in MongoDB, transforms it, and loads it into PostgreSQL for analytics.

## Architecture
1. **Data Source**: OpenWeatherMap API
2. **Staging Layer**: MongoDB (raw JSON storage)
3. **Analytics Layer**: PostgreSQL (structured data)
4. **Orchestration**: Apache Airflow
5. **Schedule**: Every 15 minutes

## Setup Instructions

### Prerequisites
- Docker and Docker Compose
- OpenWeatherMap API Key (provided: e563d30dd50bb0dbab69799cd48bb34f)

### Quick Start

1. **Clone and setup the project:**
```bash
git clone <kolacode>
cd skylogix-weather-pipeline
cp config/.env. config/.env