#!/usr/bin/env python3
"""
DBT Execution and Validation Script
==================================

This script handles running DBT models and performing comprehensive validation
between source data and DBT model outputs.

Features:
- Runs DBT models (staging, intermediate, marts)
- Validates data consistency between source and target tables
- Performs schema validation, row count checks, and data quality tests
- Supports selective model execution and validation
- Comprehensive logging and error reporting

Usage:
    python dbt_execution_validator.py --models stg_customer_service__src_custsvc_users
    python dbt_execution_validator.py --models int_customer_service__customer_service_user --validate-against analytics.stg_customer_service_user_joined
    python dbt_execution_validator.py --run-all-models --domain customer_service
"""

import asyncio
import argparse
import logging
import os
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List, Optional, Tuple
import subprocess
import json
from datetime import datetime
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

# Setup logging
log_level = os.getenv("LOG_LEVEL", "INFO").upper()
log_file = os.getenv("LOG_FILE", "dbt_execution.log")

logging.basicConfig(
    level=getattr(logging, log_level),
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler(log_file),
        logging.StreamHandler(sys.stdout)
    ]
)
logger = logging.getLogger(__name__)

try:
    import psycopg2
    import pandas as pd
except ImportError as e:
    logger.error(f"Required packages not available: {e}")
    logger.error("Please install: pip install psycopg2-binary pandas")
    sys.exit(1)

@dataclass
class DBTExecutionConfig:
    """Configuration for DBT execution and validation."""
    dbt_project_root: str
    profiles_dir: str = None
    target: str = "dev"
    validate_data: bool = True
    source_db_params: Dict[str, str] = None
    target_db_params: Dict[str, str] = None
    
    @classmethod
    def from_env(cls):
        """Create configuration from environment variables."""
        
        # Build database parameters from environment variables
        source_db_params = None
        target_db_params = None
        
        if all(os.getenv(var) for var in ["REDSHIFT_HOST", "REDSHIFT_USER", "REDSHIFT_PASSWORD"]):
            # Assume same DB for source and target for now, can be split later
            db_params = {
                'host': os.getenv("REDSHIFT_HOST"),
                'port': int(os.getenv("REDSHIFT_PORT", "5439")),
                'database': os.getenv("REDSHIFT_DATABASE"),
                'user': os.getenv("REDSHIFT_USER"),
                'password': os.getenv("REDSHIFT_PASSWORD")
            }
            source_db_params = db_params.copy()
            target_db_params = db_params.copy()
        
        return cls(
            dbt_project_root=os.getenv("DBT_PROJECT_ROOT", "./dbt"),
            profiles_dir=os.getenv("DBT_PROFILES_DIR"),
            target=os.getenv("DBT_TARGET", "dev"),
            validate_data=os.getenv("VALIDATE_DATA", "true").lower() == "true",
            source_db_params=source_db_params,
            target_db_params=target_db_params
        )

class DBTExecutor:
    """Handles DBT model execution and validation."""
    
    def __init__(self, config: DBTExecutionConfig):
        self.config = config
        self.dbt_project_root = Path(config.dbt_project_root)
        
        # Validate DBT project exists
        if not self.dbt_project_root.exists():
            raise FileNotFoundError(f"DBT project root not found: {self.dbt_project_root}")
        
        dbt_project_yml = self.dbt_project_root / "dbt_project.yml"
        if not dbt_project_yml.exists():
            raise FileNotFoundError(f"dbt_project.yml not found in: {self.dbt_project_root}")
    
    async def run_dbt_models(self, models: List[str] = None, select_pattern: str = None) -> bool:
        """Run DBT models with optional selection."""
        
        logger.info(f"🚀 Running DBT models...")
        
        # Build DBT run command with conda activation
        cmd = ["conda", "run", "-n", "dbt-env", "dbt", "run"]
        
        # Add project directory
        cmd.extend(["--project-dir", str(self.dbt_project_root)])
        
        # Add profiles directory if specified
        if self.config.profiles_dir:
            cmd.extend(["--profiles-dir", self.config.profiles_dir])
        
        # Add target
        cmd.extend(["--target", self.config.target])
        
        # Add model selection with dependencies
        if models:
            # For multiple models, run each with dependencies using + syntax
            if len(models) == 1:
                # Single model - run with all dependencies
                model_selection = f"+{models[0]}"
                cmd.extend(["--select", model_selection])
                logger.info(f"📋 Selected model with dependencies: {model_selection}")
            else:
                # Multiple models - run all with dependencies
                model_selection = " ".join([f"+{model}" for model in models])
                cmd.extend(["--select", model_selection])
                logger.info(f"📋 Selected models with dependencies: {model_selection}")
        elif select_pattern:
            cmd.extend(["--select", select_pattern])
            logger.info(f"📋 Selection pattern: {select_pattern}")
        
        # Execute DBT run
        try:
            logger.info(f"🔧 Executing: {' '.join(cmd)}")
            result = subprocess.run(
                cmd,
                cwd=self.dbt_project_root,
                capture_output=True,
                text=True,
                timeout=1800  # 30 minute timeout
            )
            
            # Log output
            if result.stdout:
                logger.info(f"DBT Output:\n{result.stdout}")
            if result.stderr:
                logger.warning(f"DBT Errors:\n{result.stderr}")
            
            if result.returncode == 0:
                logger.info("✅ DBT run completed successfully")
                return True
            else:
                logger.error(f"❌ DBT run failed with return code: {result.returncode}")
                return False
                
        except subprocess.TimeoutExpired:
            logger.error("❌ DBT run timed out after 30 minutes")
            return False
        except Exception as e:
            logger.error(f"❌ Error running DBT: {e}")
            return False
    
    async def run_dbt_tests(self, models: List[str] = None) -> bool:
        """Run DBT tests for specified models."""
        
        logger.info(f"🧪 Running DBT tests...")
        
        # Build DBT test command with conda activation
        cmd = ["conda", "run", "-n", "dbt-env", "dbt", "test"]
        
        # Add project directory
        cmd.extend(["--project-dir", str(self.dbt_project_root)])
        
        # Add profiles directory if specified
        if self.config.profiles_dir:
            cmd.extend(["--profiles-dir", self.config.profiles_dir])
        
        # Add target
        cmd.extend(["--target", self.config.target])
        
        # Add model selection for tests
        if models:
            model_selection = " ".join(models)
            cmd.extend(["--select", model_selection])
            logger.info(f"🧪 Testing models: {model_selection}")
        
        # Execute DBT test
        try:
            logger.info(f"🔧 Executing: {' '.join(cmd)}")
            result = subprocess.run(
                cmd,
                cwd=self.dbt_project_root,
                capture_output=True,
                text=True,
                timeout=900  # 15 minute timeout
            )
            
            # Log output
            if result.stdout:
                logger.info(f"DBT Test Output:\n{result.stdout}")
            if result.stderr:
                logger.warning(f"DBT Test Errors:\n{result.stderr}")
            
            if result.returncode == 0:
                logger.info("✅ DBT tests completed successfully")
                return True
            else:
                logger.error(f"❌ DBT tests failed with return code: {result.returncode}")
                return False
                
        except subprocess.TimeoutExpired:
            logger.error("❌ DBT tests timed out after 15 minutes")
            return False
        except Exception as e:
            logger.error(f"❌ Error running DBT tests: {e}")
            return False
    
    async def validate_model_data(self, model_name: str, source_table: str = None) -> Dict[str, any]:
        """Validate data consistency between source and DBT model."""
        
        if not self.config.validate_data:
            logger.info("⏩ Data validation skipped (disabled in config)")
            return {"status": "skipped", "reason": "validation disabled"}
        
        if not self.config.source_db_params or not self.config.target_db_params:
            logger.warning("⏩ Data validation skipped (database connection not configured)")
            return {"status": "skipped", "reason": "database not configured"}
        
        logger.info(f"🔍 Validating data for model: {model_name}")
        
        try:
            # Connect to databases
            source_conn = psycopg2.connect(**{k: v for k, v in self.config.source_db_params.items() if k != 'schema'})
            target_conn = psycopg2.connect(**{k: v for k, v in self.config.target_db_params.items() if k != 'schema'})
            
            validation_results = {}
            
            # Determine target table name (DBT model name in target schema)
            target_schema = os.getenv("DBT_TARGET_SCHEMA", "analytics")
            target_table = f"{target_schema}.{model_name}"
            
            # If source table not provided, try to infer from model name
            if not source_table:
                if model_name.startswith("stg_"):
                    # For staging models, extract source table name
                    source_table = model_name.replace("stg_customer_service__", "")
                    source_table = f"analytics.{source_table}"
                else:
                    logger.warning(f"Cannot infer source table for {model_name}, skipping validation")
                    return {"status": "skipped", "reason": "cannot infer source table"}
            
            logger.info(f"📊 Comparing {source_table} -> {target_table}")
            
            # 1. Row count validation
            source_count = await self._get_row_count(source_conn, source_table)
            target_count = await self._get_row_count(target_conn, target_table)
            
            validation_results["row_count"] = {
                "source_count": source_count,
                "target_count": target_count,
                "match": source_count == target_count,
                "difference": abs(source_count - target_count) if source_count and target_count else None
            }
            
            # 2. Schema validation
            source_schema = await self._get_table_schema(source_conn, source_table)
            target_schema_info = await self._get_table_schema(target_conn, target_table)
            
            validation_results["schema"] = {
                "source_columns": len(source_schema),
                "target_columns": len(target_schema_info),
                "common_columns": len(set(source_schema.keys()) & set(target_schema_info.keys())),
                "source_only": list(set(source_schema.keys()) - set(target_schema_info.keys())),
                "target_only": list(set(target_schema_info.keys()) - set(source_schema.keys()))
            }
            
            # 3. Sample data validation (if counts match and reasonable size)
            if (validation_results["row_count"]["match"] and 
                source_count and source_count < 100000):  # Only for smaller tables
                
                sample_validation = await self._validate_sample_data(
                    source_conn, target_conn, source_table, target_table
                )
                validation_results["sample_data"] = sample_validation
            
            source_conn.close()
            target_conn.close()
            
            # Determine overall validation status
            overall_status = "passed"
            if not validation_results["row_count"]["match"]:
                overall_status = "failed"
            elif validation_results["schema"]["source_only"] or validation_results["schema"]["target_only"]:
                overall_status = "warning"
            
            validation_results["status"] = overall_status
            validation_results["timestamp"] = datetime.now().isoformat()
            
            logger.info(f"✅ Validation completed for {model_name}: {overall_status}")
            return validation_results
            
        except Exception as e:
            logger.error(f"❌ Validation failed for {model_name}: {e}")
            return {"status": "error", "error": str(e), "timestamp": datetime.now().isoformat()}
    
    async def _get_row_count(self, conn, table_name: str) -> int:
        """Get row count for a table."""
        try:
            cursor = conn.cursor()
            cursor.execute(f"SELECT COUNT(*) FROM {table_name}")
            count = cursor.fetchone()[0]
            cursor.close()
            return count
        except Exception as e:
            logger.warning(f"Could not get row count for {table_name}: {e}")
            return None
    
    async def _get_table_schema(self, conn, table_name: str) -> Dict[str, str]:
        """Get table schema information."""
        try:
            cursor = conn.cursor()
            
            # Split table name into schema and table
            if '.' in table_name:
                schema, table = table_name.split('.', 1)
            else:
                schema, table = 'public', table_name
            
            cursor.execute("""
                SELECT column_name, data_type 
                FROM information_schema.columns 
                WHERE table_schema = %s AND table_name = %s
                ORDER BY ordinal_position
            """, (schema, table))
            
            schema_info = {}
            for row in cursor.fetchall():
                schema_info[row[0]] = row[1]
            
            cursor.close()
            return schema_info
            
        except Exception as e:
            logger.warning(f"Could not get schema for {table_name}: {e}")
            return {}
    
    async def _validate_sample_data(self, source_conn, target_conn, source_table: str, target_table: str) -> Dict:
        """Validate sample data between source and target tables."""
        try:
            # Get common columns
            source_schema = await self._get_table_schema(source_conn, source_table)
            target_schema = await self._get_table_schema(target_conn, target_table)
            common_columns = list(set(source_schema.keys()) & set(target_schema.keys()))
            
            if not common_columns:
                return {"status": "no_common_columns"}
            
            # Sample 1000 rows from each table
            columns_str = ", ".join([f'"{col}"' for col in common_columns[:10]])  # Limit to first 10 columns
            
            source_cursor = source_conn.cursor()
            target_cursor = target_conn.cursor()
            
            source_cursor.execute(f"SELECT {columns_str} FROM {source_table} LIMIT 1000")
            source_data = source_cursor.fetchall()
            
            target_cursor.execute(f"SELECT {columns_str} FROM {target_table} LIMIT 1000")
            target_data = target_cursor.fetchall()
            
            source_cursor.close()
            target_cursor.close()
            
            # Compare sample data
            matches = sum(1 for s, t in zip(source_data, target_data) if s == t)
            total_compared = min(len(source_data), len(target_data))
            
            return {
                "status": "completed",
                "sample_size": total_compared,
                "matching_rows": matches,
                "match_percentage": (matches / total_compared * 100) if total_compared > 0 else 0,
                "columns_compared": len(common_columns[:10])
            }
            
        except Exception as e:
            logger.warning(f"Sample data validation failed: {e}")
            return {"status": "error", "error": str(e)}
    
    async def run_and_validate_models(self, models: List[str], source_tables: Dict[str, str] = None) -> Dict[str, any]:
        """Run DBT models and validate their output."""
        
        results = {
            "execution_results": {},
            "validation_results": {},
            "overall_status": "success",
            "timestamp": datetime.now().isoformat()
        }
        
        # 1. Run DBT models
        logger.info(f"🚀 Running {len(models)} DBT models...")
        execution_success = await self.run_dbt_models(models)
        results["execution_results"]["dbt_run"] = execution_success
        
        if not execution_success:
            results["overall_status"] = "failed"
            logger.error("❌ DBT execution failed, skipping validation")
            return results
        
        # 2. Run DBT tests
        logger.info(f"🧪 Running DBT tests...")
        test_success = await self.run_dbt_tests(models)
        results["execution_results"]["dbt_test"] = test_success
        
        if not test_success:
            results["overall_status"] = "warning"
            logger.warning("⚠️ DBT tests failed, but continuing with validation")
        
        # 3. Validate each model
        if self.config.validate_data:
            logger.info(f"🔍 Validating {len(models)} models...")
            
            for model in models:
                source_table = source_tables.get(model) if source_tables else None
                validation_result = await self.validate_model_data(model, source_table)
                results["validation_results"][model] = validation_result
                
                if validation_result.get("status") == "failed":
                    results["overall_status"] = "failed"
                elif validation_result.get("status") == "warning" and results["overall_status"] != "failed":
                    results["overall_status"] = "warning"
        
        # Summary
        passed_validations = sum(1 for v in results["validation_results"].values() if v.get("status") == "passed")
        total_validations = len(results["validation_results"])
        
        logger.info(f"📊 Execution Summary:")
        logger.info(f"   • DBT Run: {'✅' if execution_success else '❌'}")
        logger.info(f"   • DBT Tests: {'✅' if test_success else '❌'}")
        logger.info(f"   • Overall Status: {results['overall_status']}")
        
        return results

async def main():
    """Main entry point."""
    parser = argparse.ArgumentParser(description="Run DBT models and validate data")
    parser.add_argument("--models", help="Comma-separated list of model names to run")
    parser.add_argument("--select", help="DBT select pattern (e.g., 'staging', 'tag:customer_service')")
    parser.add_argument("--run-all-models", action="store_true", help="Run all models in the project")
    parser.add_argument("--domain", help="Domain to run (e.g., customer_service)")
    parser.add_argument("--validate-against", help="JSON mapping of model:source_table for validation")
    parser.add_argument("--skip-validation", action="store_true", help="Skip data validation")
    parser.add_argument("--skip-tests", action="store_true", help="Skip DBT tests")
    
    args = parser.parse_args()
    
    # Load configuration
    config = DBTExecutionConfig.from_env()
    
    if args.skip_validation:
        config.validate_data = False
    
    # Create executor
    executor = DBTExecutor(config)
    
    try:
        # Determine models to run
        models = []
        select_pattern = None
        
        if args.models:
            models = [name.strip() for name in args.models.split(',')]
        elif args.select:
            select_pattern = args.select
        elif args.domain:
            select_pattern = f"tag:{args.domain}"
        elif args.run_all_models:
            select_pattern = "*"
        else:
            parser.error("Must specify --models, --select, --domain, or --run-all-models")
        
        # Parse source table mappings
        source_tables = {}
        if args.validate_against:
            try:
                source_tables = json.loads(args.validate_against)
            except json.JSONDecodeError:
                logger.warning("Invalid JSON for --validate-against, ignoring")
        
        # Run models and validation
        if models:
            results = await executor.run_and_validate_models(models, source_tables)
        else:
            # Use DBT selection pattern
            run_success = await executor.run_dbt_models(select_pattern=select_pattern)
            if not run_success:
                logger.error("❌ DBT execution failed")
                sys.exit(1)
            
            if not args.skip_tests:
                test_success = await executor.run_dbt_tests()
                if not test_success:
                    logger.warning("⚠️ DBT tests failed")
            
            logger.info("✅ DBT execution completed")
            results = {"overall_status": "success"}
        
        # Exit with appropriate code
        if results["overall_status"] == "failed":
            sys.exit(1)
        elif results["overall_status"] == "warning":
            sys.exit(2)  # Warning exit code
        else:
            sys.exit(0)
            
    except KeyboardInterrupt:
        logger.info("DBT execution interrupted by user")
        sys.exit(1)
    except Exception as e:
        logger.error(f"Unexpected error: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)

if __name__ == "__main__":
    asyncio.run(main())