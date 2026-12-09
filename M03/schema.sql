CREATE TABLE IF NOT EXISTS traffic_sensors (
  snapshot_id VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  id INT NOT NULL,
  element_type VARCHAR(16) NOT NULL,
  district TINYINT UNSIGNED,
  internal_code VARCHAR(64) NOT NULL,
  name VARCHAR(255),
  utm_x DECIMAL(28,19) NOT NULL,
  utm_y DECIMAL(28,19) NOT NULL,
  longitude DECIMAL(28,19),
  latitude DECIMAL(28,19),
  lanes TINYINT UNSIGNED,
  max_speed SMALLINT UNSIGNED,
  osm_name VARCHAR(255),
  PRIMARY KEY (snapshot_id, id),
  CHECK (id >= 0),
  CHECK (longitude BETWEEN -180 AND 180),
  CHECK (latitude BETWEEN -90 AND 90)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
