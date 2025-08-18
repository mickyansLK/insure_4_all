# Insure4All Pipeline

Welcome to the **Insure4All Pipeline** project! This repository contains all source code, transformations, and utilities for the data pipeline.

---

## 💼 Business Problem

This pipeline addresses the challenge of consolidating, transforming, and analyzing raw data from multiple sources to provide accurate, timely insights for operational decision-making and reporting. By automating data ingestion, cleaning, and aggregation, the pipeline enables stakeholders to monitor key metrics and anomalies, supporting improved resource allocation and business performance.

---

## 🗺️ Pipeline Diagram

![Pipeline Diagram](./docs/pipeline_diagram.png)

---

## 📁 Project Structure

- **explorations/**  
  Ad-hoc notebooks for data exploration and analysis.

- **transformations/**  
  All dataset definitions and transformation scripts.  
  _Each dataset is defined in a separate file for modularity._

- **utilities/**  
  Utility functions and Python modules used throughout the pipeline.

---

## 🚀 Getting Started

1. **Explore Transformations**  
   Navigate to the `transformations` folder.  
   - Review the sample file: `transform_customers.py` for syntax and structure.
   - Reference: [Databricks DLT Python Reference](https://docs.databricks.com/dlt/python-ref.html)

2. **Run Code**
   - Use **Run file** to execute and preview a single transformation.
   - Use **Run pipeline** to execute all transformations in the pipeline.

3. **Add New Datasets**
   - Click **+ Add** in the file browser to create a new dataset definition.

4. **Schedule Pipeline**
   - Use the **Schedule** feature to automate pipeline runs.

---

## 📚 Resources

- [Databricks DLT Documentation](https://docs.databricks.com/dlt)
- [DLT Python Reference](https://docs.databricks.com/dlt/python-ref.html)

---

## 🤝 Contributing

1. Fork the repository and create a new branch for your feature or bugfix.
2. Ensure code is modular and well-documented.
3. Submit a pull request with a clear description of your changes.

---

## 📝 Notes

- Follow the existing file and folder conventions for consistency.
- For questions or support, refer to the documentation links above.

---