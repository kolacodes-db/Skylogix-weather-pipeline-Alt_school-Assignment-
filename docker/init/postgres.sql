CREATE DATABASE weather_analytics;

\c weather_analytics;

CREATE TABLE weather_readings (
    id SERIAL PRIMARY KEY,
    city VARCHAR(100) NOT NULL,
    country VARCHAR(10) NOT NULL,
    observed_at TIMESTAMP NOT NULL,
    lat NUMERIC(9,6),
    lon NUMERIC(9,6),
    temp_c NUMERIC(5,2),
    feels_like_c NUMERIC(5,2),
    pressure_hpa INTEGER,
    humidity_pct INTEGER,
    wind_speed_ms NUMERIC(5,2),
    wind_deg INTEGER,
    cloud_pct INTEGER,
    visibility_m INTEGER,
    rain_1h_mm NUMERIC(5,2) DEFAULT 0.0,
    snow_1h_mm NUMERIC(5,2) DEFAULT 0.0,
    condition_main VARCHAR(50),
    condition_description VARCHAR(100),
    ingested_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(city, observed_at)
);

CREATE INDEX idx_city_observed ON weather_readings(city, observed_at);
CREATE INDEX idx_observed_at ON weather_readings(observed_at);
CREATE INDEX idx_conditions ON weather_readings(condition_main);

COMMENT ON TABLE weather_readings IS 'Weather data for Skylogix operational cities';