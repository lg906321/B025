CREATE DATABASE IF NOT EXISTS log_system;
USE log_system;

CREATE TABLE IF NOT EXISTS logs (
    id INT AUTO_INCREMENT PRIMARY KEY,
    level VARCHAR(20) NOT NULL,
    message TEXT NOT NULL,
    timestamp DATETIME NOT NULL,
    source VARCHAR(100) DEFAULT NULL,
    INDEX idx_level (level),
    INDEX idx_timestamp (timestamp)
);
