CREATE DATABASE IF NOT EXISTS commercial_pharma_db;
USE commercial_pharma_db;

CREATE TABLE IF NOT EXISTS Dim_HCP (
 hcp_sk BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
 hcp_id VARCHAR(20) NOT NULL, npi VARCHAR(15) NOT NULL,
 full_name VARCHAR(100) NOT NULL, specialty VARCHAR(50) NOT NULL,
 clinic_city VARCHAR(50) NOT NULL, territory_code VARCHAR(20) NOT NULL,
 tier VARCHAR(20) NOT NULL, email VARCHAR(100) NULL,
 eff_start_date DATETIME NOT NULL, eff_end_date DATETIME NOT NULL,
 is_current BOOLEAN NOT NULL, created_date DATETIME NOT NULL, modified_date DATETIME NOT NULL,
 INDEX idx_hcp_nk_current (hcp_id,is_current),
 INDEX idx_hcp_validity (hcp_id,eff_start_date,eff_end_date)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS Dim_Product (
 product_sk BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
 product_id VARCHAR(20) NOT NULL UNIQUE, brand_name VARCHAR(100) NOT NULL,
 therapeutic_area VARCHAR(50) NOT NULL, unit_price DECIMAL(10,2) NOT NULL,
 rebate_pct DECIMAL(5,2) NOT NULL DEFAULT 0.00,
 launch_date DATE NOT NULL, launch_year INT NOT NULL,
 CONSTRAINT chk_product_price CHECK (unit_price > 0),
 CONSTRAINT chk_rebate CHECK (rebate_pct >= 0 AND rebate_pct <= 100)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS Fact_Rx_Sales (
 rx_id VARCHAR(20) NOT NULL PRIMARY KEY, rx_date DATE NOT NULL,
 hcp_sk BIGINT NOT NULL, product_sk BIGINT NOT NULL,
 trx_qty INT NOT NULL, nrx_qty INT NOT NULL,
 gross_sales_amt DECIMAL(12,2) NOT NULL, discount_amt DECIMAL(12,2) NOT NULL,
 net_sales_amt DECIMAL(12,2) NOT NULL, nrx_pct DECIMAL(5,2) NOT NULL,
 CONSTRAINT fk_fact_hcp FOREIGN KEY (hcp_sk) REFERENCES Dim_HCP(hcp_sk),
 CONSTRAINT fk_fact_product FOREIGN KEY (product_sk) REFERENCES Dim_Product(product_sk),
 CONSTRAINT chk_trx CHECK (trx_qty > 0),
 CONSTRAINT chk_nrx CHECK (nrx_qty >= 0 AND nrx_qty <= trx_qty)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS control_table (
 table_id VARCHAR(50) NOT NULL PRIMARY KEY,
 max_created_date DATETIME NOT NULL, max_modified_date DATETIME NOT NULL
) ENGINE=InnoDB;

-- Explicitly reserve the signed surrogate key -1 for the unknown HCP.
INSERT INTO Dim_HCP
(hcp_sk,hcp_id,npi,full_name,specialty,clinic_city,territory_code,tier,email,
 eff_start_date,eff_end_date,is_current,created_date,modified_date)
SELECT -1,'UNKNOWN','UNKNOWN','UNKNOWN','GENERAL PRACTICE','Unknown','UNASSIGNED',
       'Standard','not_provided@unknown.com','1900-01-01 00:00:00',
       '9999-12-31 23:59:59',TRUE,'1900-01-01 00:00:00','1900-01-01 00:00:00'
WHERE NOT EXISTS (SELECT 1 FROM Dim_HCP WHERE hcp_sk=-1);

INSERT INTO control_table(table_id,max_created_date,max_modified_date)
VALUES ('Dim_HCP','1900-01-01 00:00:00','1900-01-01 00:00:00')
ON DUPLICATE KEY UPDATE table_id=VALUES(table_id);
