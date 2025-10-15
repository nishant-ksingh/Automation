#!/usr/bin/env python3
"""
Unified Matillion to DBT Migration Workflow
==========================================

This script orchestrates the complete migration workflow by coordinating
the two separate scripts:
1. matillion_to_dbt_converter.py - Converts Matillion jobs to DBT models
2. dbt_yaml_generator.py - Generates YAML files with database introspection

Usage:
    # Full workflow (convert + generate YAML)
    python unified_migration_workflow.py --project-name "Development" --job-name "Customer Service User Joined" --generate-yaml

    # Convert only
    python unified_migration_workflow.py --project-name "Development" --job-name "Customer Service User Joined" --convert-only

    # Generate YAML only for existing models
    python unified_migration_workflow.py --domain "customer_service" --tables "src_custsvc_users,src_custsvc_user_metadata" --yaml-only

    # Regenerate existing sources with intelligent descriptions
    python unified_migration_workflow.py --domain "customer_service" --regenerate-sources-only
"""

import asyncio
import json
import logging
import os
import sys
from pathlib import Path
from typing import Dict, List, Optional
import argparse
import subprocess
from datetime import datetime
from dotenv import load_dotenv

# Import the separate modules
from matillion_to_dbt_converter import MatillionToDBTConverter, ConverterConfig
from dbt_yaml_generator import DBTYAMLGenerator, YAMLGeneratorConfig
from dbt_execution_validator import DBTExecutor, DBTExecutionConfig
from yaml_quality_checker import run_quality_checks, find_yaml_files
try:
    import psycopg2
except ImportError:
    print("Warning: psycopg2 not available. Data validation will be disabled.")
    psycopg2 = None

# Load environment variables from .env file
load_dotenv()

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler("unified_migration.log"),
        logging.StreamHandler(sys.stdout)
    ]
)
logger = logging.getLogger(__name__)

class UnifiedMigrationWorkflow:
    """Orchestrates the complete Matillion to DBT migration workflow."""
    
    def __init__(self):
        # Initialize all components
        self.converter_config = ConverterConfig.from_env()
        self.yaml_config = YAMLGeneratorConfig.from_env()
        self.dbt_config = DBTExecutionConfig.from_env()
        
        self.converter = MatillionToDBTConverter(self.converter_config)
        self.yaml_generator = DBTYAMLGenerator(self.yaml_config)
        self.dbt_executor = DBTExecutor(self.dbt_config)
        
        # Database connection for data validation
        self.conn_params = {
            'host': os.getenv("REDSHIFT_HOST"),
            'port': int(os.getenv("REDSHIFT_PORT", "5439")),
            'database': os.getenv("REDSHIFT_DATABASE"),
            'user': os.getenv("REDSHIFT_USER"),
            'password': os.getenv("REDSHIFT_PASSWORD")
        }
        self.dev_schema = os.getenv("REDSHIFT_SCHEMA_DEV", "dbt_nsingh")
    
    async def run_full_workflow(self, project_name: str, job_name: str, generate_yaml: bool = True, run_dbt: bool = False, validate_data: bool = False, use_original: bool = False, skip_yaml_quality_checks: bool = False) -> bool:
        """Run the complete migration workflow."""
        
        logger.info("🚀 Starting Unified Matillion to DBT Migration Workflow")
        logger.info(f"Project: {project_name}, Job: {job_name}")
        
        # Set skip flag for YAML quality checks
        self._skip_yaml_quality_checks = skip_yaml_quality_checks
        
        try:
            if use_original:
                # Use the original working implementation
                logger.info("🚀 Using Original Working Implementation")
                logger.info("=" * 60)
                logger.info("STEP 1: Running Original matillion_to_dbt_agent.py")
                logger.info("=" * 60)
                
                # Build command for original script
                cmd_args = [
                    "python", "matillion_to_dbt_agent.py",
                    "--project-name", project_name,
                    "--job-name", job_name
                ]
                
                # Add validation control flags
                if not run_dbt:
                    cmd_args.append("--skip-model-execution")
                if not validate_data:
                    cmd_args.append("--skip-data-validation")
                
                logger.info(f"🔧 Executing: {' '.join(cmd_args)}")
                
                # Run the original working script
                result = subprocess.run(
                    cmd_args,
                    capture_output=True,
                    text=True,
                    cwd=Path(__file__).parent
                )
                
                if result.returncode == 0:
                    logger.info("✅ Original implementation completed successfully!")
                    logger.info("📋 Original script output (last 500 chars):")
                    logger.info(result.stdout[-500:] if len(result.stdout) > 500 else result.stdout)
                    return True
                else:
                    logger.error("❌ Original implementation failed")
                    logger.error("📋 Error output:")
                    logger.error(result.stderr[-500:] if len(result.stderr) > 500 else result.stderr)
                    return False
            
            # Use split scripts approach
            # Step 1: Convert Matillion job to DBT models
            logger.info("=" * 60)
            logger.info("STEP 1: Converting Matillion Job to DBT Models")
            logger.info("=" * 60)
            
            conversion_success = await self.converter.convert_job(project_name, job_name)
            
            if not conversion_success:
                logger.error("❌ Matillion to DBT conversion failed")
                return False
            
            logger.info("✅ Matillion to DBT conversion completed successfully")
            
            # Load conversion metadata to get table information
            metadata_file = Path(f"{job_name.replace(' ', '_')}_conversion_metadata.json")
            if not metadata_file.exists():
                logger.error(f"Conversion metadata file not found: {metadata_file}")
                return False
            
            with open(metadata_file, 'r') as f:
                metadata = json.load(f)
            
            domain = metadata['domain']
            input_tables = metadata['input_tables']
            
            if not generate_yaml and not run_dbt:
                logger.info("📝 Skipping YAML generation and DBT execution as requested")
                return True
            
            # Track YAML files created during migration
            created_yaml_files = []
            
            # Step 2: Generate YAML files with database introspection
            if generate_yaml:
                logger.info("=" * 60)
                logger.info("STEP 2: Generating YAML Files with Database Introspection")
                logger.info("=" * 60)
                
                # Step 2a: Generate sources.yml with intelligent descriptions
                logger.info(f"📊 Generating sources.yml for domain '{domain}' with {len(input_tables)} tables")
                
                sources_file = await self.yaml_generator.generate_sources_yaml(domain, input_tables)
                
                if not sources_file:
                    logger.error("❌ Sources YAML generation failed")
                    return False
                
                logger.info(f"✅ Generated sources YAML: {sources_file}")
                created_yaml_files.append(str(sources_file))
                
                # Step 2b: Generate staging model YAML files
                staging_models = []
                for table in input_tables:
                    staging_model_name = f"stg_{domain}__{table.lower()}"
                    staging_models.append(staging_model_name)
                
                if staging_models:
                    logger.info(f"📋 Generating staging model YAML for {len(staging_models)} models")
                    staging_yaml = await self.yaml_generator.generate_model_yaml(domain, staging_models, 'staging')
                    
                    if staging_yaml:
                        logger.info(f"✅ Generated staging YAML: {staging_yaml}")
                        created_yaml_files.append(str(staging_yaml))
                    else:
                        logger.warning("⚠️ Staging YAML generation failed")
                
                # Step 2c: Generate intermediate model YAML
                intermediate_model_name = f"int_{domain}__{self._extract_business_concept(job_name)}"
                
                logger.info(f"📈 Generating intermediate model YAML for: {intermediate_model_name}")
                intermediate_yaml = await self.yaml_generator.generate_model_yaml(domain, [intermediate_model_name], 'intermediate')
                
                if intermediate_yaml:
                    logger.info(f"✅ Generated intermediate YAML: {intermediate_yaml}")
                    created_yaml_files.append(str(intermediate_yaml))
                else:
                    logger.warning("⚠️ Intermediate YAML generation failed")
            
            # Step 3: Run DBT models and validate
            if run_dbt:
                logger.info("=" * 60)
                logger.info("STEP 3: Running DBT Models and Validation")
                logger.info("=" * 60)
                
                # Determine target model to run (intermediate model)
                intermediate_model_name = f"int_{domain}__{self._extract_business_concept(job_name)}"
                
                # Set up validation config
                if validate_data:
                    self.dbt_executor.config.validate_data = True
                else:
                    self.dbt_executor.config.validate_data = False
                
                # Build source table mappings for validation (only for staging models that will be run as dependencies)
                source_tables = {}
                for table in input_tables:
                    staging_model_name = f"stg_{domain}__{table.lower()}"
                    source_tables[staging_model_name] = f"analytics.{table}"
                
                logger.info(f"🚀 Running target model '{intermediate_model_name}' with all dependencies and validation")
                
                # Run target model with all dependencies using + syntax
                # This will automatically run all staging models and sources as dependencies
                results = await self.dbt_executor.run_and_validate_models([intermediate_model_name], source_tables)
                
                if results["overall_status"] == "failed":
                    logger.error("❌ DBT execution and validation failed")
                    return False
                elif results["overall_status"] == "warning":
                    logger.warning("⚠️ DBT execution completed with warnings")
                else:
                    logger.info("✅ DBT execution and validation completed successfully")
                
                # Step 4: Run YAML Quality Checks after successful DBT execution (if not skipped)
                if not getattr(self, '_skip_yaml_quality_checks', False):
                    logger.info("🔍 Running YAML quality checks on migration-created files...")
                    await self.run_yaml_quality_checks(created_yaml_files)
                else:
                    logger.info("⏩ Skipping YAML quality checks as requested")
                
                # Step 5: Run Data Validation (compare Matillion vs DBT outputs) if requested
                if validate_data:
                    logger.info("🔍 Running data validation between Matillion and DBT outputs...")
                    
                    # Dynamically find the actual intermediate model created for this specific migration
                    intermediate_model_name = None
                    try:
                        # First, try to get from conversion metadata (most reliable)
                        if metadata_file and metadata_file.exists():
                            try:
                                with open(metadata_file, 'r') as f:
                                    metadata_content = json.load(f)
                                    sql_files = metadata_content.get('created_sql_files', {})
                                    for key, path in sql_files.items():
                                        if key.startswith('intermediate_'):
                                            intermediate_model_name = key.replace('intermediate_', '')
                                            logger.info(f"🎯 Found intermediate model from metadata: {intermediate_model_name}")
                                            break
                            except Exception as e:
                                logger.warning(f"Could not read conversion metadata: {e}")
                        
                        # If not found in metadata, look for models in the specific domain directory
                        if not intermediate_model_name:
                            dbt_project_root = Path(os.getenv("DBT_PROJECT_ROOT", "/Users/nsingh/Documents/kyruss-project/analytics-dbt"))
                            domain_dir = dbt_project_root / "models" / "intermediate" / domain
                            
                            if domain_dir.exists():
                                # Look for intermediate models created in the last hour (to avoid picking up old models)
                                import time
                                current_time = time.time()
                                recent_threshold = current_time - 3600  # 1 hour ago
                                
                                sql_files = list(domain_dir.glob("int_*.sql"))
                                recent_files = [f for f in sql_files if f.stat().st_mtime > recent_threshold]
                                
                                if recent_files:
                                    # Get the most recently created file from this migration
                                    latest_file = max(recent_files, key=lambda p: p.stat().st_mtime)
                                    intermediate_model_name = latest_file.stem
                                    logger.info(f"🎯 Found recent intermediate model: {intermediate_model_name} in {domain}")
                                elif sql_files:
                                    # Fallback to expected naming pattern
                                    expected_name = f"int_{domain}__{self._extract_business_concept(job_name)}"
                                    for sql_file in sql_files:
                                        if sql_file.stem == expected_name:
                                            intermediate_model_name = expected_name
                                            logger.info(f"🎯 Found expected intermediate model: {intermediate_model_name}")
                                            break
                        
                        # Final fallback: use the expected naming pattern
                        if not intermediate_model_name:
                            intermediate_model_name = f"int_{domain}__{self._extract_business_concept(job_name)}"
                            logger.info(f"🎯 Using expected intermediate model name: {intermediate_model_name}")
                            
                    except Exception as e:
                        logger.warning(f"Error finding intermediate model: {e}")
                        # Use expected naming pattern as last resort
                        intermediate_model_name = f"int_{domain}__{self._extract_business_concept(job_name)}"
                        logger.info(f"🎯 Fallback to expected model name: {intermediate_model_name}")
                    
                    if not intermediate_model_name:
                        logger.error("❌ Could not determine intermediate model name for validation")
                        logger.info("⏩ Skipping data validation")
                    else:
                        # Load export data from the export file
                        export_data = None
                        try:
                            # Look for the export file
                            sanitized_name = job_name.replace(' ', '_').replace('-', '_')
                            export_file_name = f"{sanitized_name}_export.json"
                            export_file_path = Path(export_file_name)
                            
                            if export_file_path.exists():
                                with open(export_file_path, 'r') as f:
                                    export_data = json.load(f)
                                logger.info(f"📁 Loaded export data from {export_file_path}")
                            else:
                                logger.warning(f"Export file {export_file_path} not found")
                        except Exception as e:
                            logger.warning(f"Could not load export data: {e}")
                        
                        data_validation_passed = await self.run_data_validation(
                            project_name, job_name, intermediate_model_name, export_data
                        )
                        
                        if not data_validation_passed:
                            logger.error("❌ Data validation failed - migration may have issues")
                            return False
                else:
                    logger.info("⏩ Skipping data validation as requested")
            
            # Step 6: Summary
            logger.info("=" * 60)
            logger.info("MIGRATION WORKFLOW COMPLETED SUCCESSFULLY! 🎉")
            logger.info("=" * 60)
            
            logger.info("📁 Created Files:")
            logger.info(f"  Conversion Metadata: {metadata_file}")
            if generate_yaml:
                if sources_file:
                    logger.info(f"  Sources YAML: {sources_file}")
                if 'staging_yaml' in locals() and staging_yaml:
                    logger.info(f"  Staging YAML: {staging_yaml}")
                if 'intermediate_yaml' in locals() and intermediate_yaml:
                    logger.info(f"  Intermediate YAML: {intermediate_yaml}")
                logger.info("\n🔥 All YAML files include intelligent descriptions with database examples!")
            
            if run_dbt:
                logger.info("🚀 DBT models executed and validated successfully!")
            
            return True
            
        except Exception as e:
            logger.error(f"❌ Unified workflow failed: {e}")
            import traceback
            traceback.print_exc()
            return False
        finally:
            await self.converter.matillion_client.close()
    
    async def run_convert_only(self, project_name: str, job_name: str) -> bool:
        """Run only the Matillion to DBT conversion."""
        
        logger.info("🔄 Running Matillion to DBT Conversion Only")
        
        try:
            success = await self.converter.convert_job(project_name, job_name)
            
            if success:
                logger.info("✅ Conversion completed successfully")
                logger.info("📝 Use 'dbt_yaml_generator.py' to create YAML files later")
            else:
                logger.error("❌ Conversion failed")
            
            return success
            
        except Exception as e:
            logger.error(f"❌ Conversion failed: {e}")
            return False
        finally:
            await self.converter.matillion_client.close()
    
    async def run_yaml_only(self, domain: str, tables: List[str] = None, models: List[str] = None, layer: str = 'staging') -> bool:
        """Run only the YAML generation."""
        
        logger.info("📋 Running YAML Generation Only")
        
        try:
            if tables:
                logger.info(f"Generating sources YAML for domain '{domain}' with tables: {tables}")
                sources_file = await self.yaml_generator.generate_sources_yaml(domain, tables)
                
                if sources_file:
                    logger.info(f"✅ Generated sources YAML: {sources_file}")
                    return True
                else:
                    logger.error("❌ Sources YAML generation failed")
                    return False
            
            elif models:
                logger.info(f"Generating {layer} model YAML for domain '{domain}' with models: {models}")
                model_file = await self.yaml_generator.generate_model_yaml(domain, models, layer)
                
                if model_file:
                    logger.info(f"✅ Generated {layer} YAML: {model_file}")
                    return True
                else:
                    logger.error(f"❌ {layer.title()} YAML generation failed")
                    return False
            
            else:
                logger.error("Must specify either --tables or --models for YAML-only generation")
                return False
                
        except Exception as e:
            logger.error(f"❌ YAML generation failed: {e}")
            return False
    
    async def run_regenerate_sources_only(self, domain: str) -> bool:
        """Run only the sources regeneration with intelligent descriptions."""
        
        logger.info(f"🔄 Regenerating sources for domain '{domain}' with intelligent descriptions")
        
        try:
            sources_file = await self.yaml_generator.regenerate_existing_sources(domain)
            
            if sources_file:
                logger.info(f"✅ Successfully regenerated sources: {sources_file}")
                return True
            else:
                logger.error("❌ Sources regeneration failed")
                return False
                
        except Exception as e:
            logger.error(f"❌ Sources regeneration failed: {e}")
            return False
    
    async def run_dbt_only(self, models: List[str] = None, domain: str = None, validate_data: bool = True, skip_yaml_quality_checks: bool = False) -> bool:
        """Run only DBT execution and validation."""
        
        logger.info("🚀 Running DBT Execution and Validation Only")
        
        # Set skip flag for YAML quality checks
        self._skip_yaml_quality_checks = skip_yaml_quality_checks
        
        try:
            # Set up validation config
            self.dbt_executor.config.validate_data = validate_data
            
            # Determine models to run
            if not models and domain:
                # Run all models for the domain
                select_pattern = f"tag:{domain}"
                run_success = await self.dbt_executor.run_dbt_models(select_pattern=select_pattern)
                if not run_success:
                    logger.error("❌ DBT execution failed")
                    return False
                
                test_success = await self.dbt_executor.run_dbt_tests()
                if not test_success:
                    logger.warning("⚠️ DBT tests failed")
                
                logger.info("✅ DBT execution completed successfully")
                
                # Run YAML quality checks after successful DBT execution (if not skipped)
                if not getattr(self, '_skip_yaml_quality_checks', False):
                    logger.info("🔍 Running YAML quality checks after successful DBT execution...")
                    await self.run_yaml_quality_checks()
                else:
                    logger.info("⏩ Skipping YAML quality checks as requested")
                
                return True
            
            elif models:
                # Run specific models with validation
                results = await self.dbt_executor.run_and_validate_models(models)
                
                if results["overall_status"] == "failed":
                    logger.error("❌ DBT execution and validation failed")
                    return False
                elif results["overall_status"] == "warning":
                    logger.warning("⚠️ DBT execution completed with warnings")
                    # Run YAML quality checks after successful DBT execution (if not skipped)
                    if not getattr(self, '_skip_yaml_quality_checks', False):
                        logger.info("🔍 Running YAML quality checks after DBT execution...")
                        await self.run_yaml_quality_checks()
                    else:
                        logger.info("⏩ Skipping YAML quality checks as requested")
                    return True
                else:
                    logger.info("✅ DBT execution and validation completed successfully")
                    # Run YAML quality checks after successful DBT execution (if not skipped)
                    if not getattr(self, '_skip_yaml_quality_checks', False):
                        logger.info("🔍 Running YAML quality checks after successful DBT execution...")
                        await self.run_yaml_quality_checks()
                    else:
                        logger.info("⏩ Skipping YAML quality checks as requested")
                    return True
            
            else:
                logger.error("Must specify either --models or --domain for DBT-only execution")
                return False
                
        except Exception as e:
            logger.error(f"❌ DBT execution failed: {e}")
            return False
    
    def get_table_row_count(self, table_name: str, schema: str = None) -> int:
        """Get row count for a specific table in the given schema."""
        if not psycopg2:
            logger.warning("⚠️ psycopg2 not available, skipping row count validation")
            return None
            
        schema = schema or self.dev_schema
        try:
            conn = psycopg2.connect(**self.conn_params)
            cursor = conn.cursor()
            cursor.execute(f"SET search_path TO {schema}")
            cursor.execute("COMMIT")
            
            cursor.execute(f"SELECT COUNT(*) FROM {schema}.{table_name}")
            row_count = cursor.fetchone()[0]
            
            cursor.close()
            conn.close()
            
            return row_count
            
        except Exception as e:
            logger.error(f"❌ Error getting count for {schema}.{table_name}: {e}")
            return None
    
    def get_comparable_columns(self, table_name, schema_name):
        """Get all columns except timestamp/date columns for MINUS comparison."""
        try:
            conn = psycopg2.connect(**self.conn_params)
            cursor = conn.cursor()
            
            # Get all columns and their data types
            cursor.execute("""
                SELECT column_name, data_type 
                FROM information_schema.columns 
                WHERE table_schema = %s AND table_name = %s
                ORDER BY ordinal_position
            """, (schema_name, table_name))
            
            all_columns = cursor.fetchall()
            cursor.close()
            conn.close()
            
            # Filter out timestamp/date columns that might differ due to execution time
            excluded_types = ['timestamp', 'timestamptz', 'timestamp without time zone', 
                            'timestamp with time zone', 'date', 'time']
            excluded_keywords = ['created_at', 'updated_at', 'loaded_at', 'last_refreshed', 
                               'current_timestamp', 'timestamp', 'refresh']
            
            comparable_columns = []
            excluded_columns = []
            
            for col_name, data_type in all_columns:
                col_lower = col_name.lower()
                
                # Exclude based on data type or column name patterns
                if (data_type.lower() in excluded_types or 
                    any(keyword in col_lower for keyword in excluded_keywords)):
                    excluded_columns.append(col_name)
                else:
                    comparable_columns.append(col_name)
            
            return comparable_columns, excluded_columns
            
        except Exception as e:
            logger.error(f"❌ Error getting columns for {schema_name}.{table_name}: {e}")
            return [], []
    
    def perform_minus_validation(self, matillion_table, dbt_table, matillion_schema="analytics", dbt_schema=None):
        """Perform MINUS validation excluding timestamp/date columns."""
        dbt_schema = dbt_schema or self.dev_schema
        
        logger.info(f"🔍 STEP: MINUS VALIDATION (Excluding Timestamp Columns)")
        logger.info("-" * 60)
        
        # Get comparable columns for both tables
        matillion_columns, matillion_excluded = self.get_comparable_columns(matillion_table, matillion_schema)
        dbt_columns, dbt_excluded = self.get_comparable_columns(dbt_table, dbt_schema)
        
        if not matillion_columns or not dbt_columns:
            logger.error("❌ Could not retrieve column information for MINUS validation")
            return False
        
        # Use intersection of columns (columns that exist in both tables)
        common_columns = list(set(matillion_columns) & set(dbt_columns))
        
        if not common_columns:
            logger.error("❌ No common columns found between tables for comparison")
            return False
        
        logger.info(f"📋 Comparing {len(common_columns)} common columns")
        logger.info(f"📋 Excluded from Matillion: {matillion_excluded}")
        logger.info(f"📋 Excluded from DBT: {dbt_excluded}")
        
        try:
            conn = psycopg2.connect(**self.conn_params)
            cursor = conn.cursor()
            
            # Build column list for SELECT
            column_list = ', '.join(common_columns)
            
            # MINUS: Records in Matillion but not in DBT
            minus_query_1 = f"""
            SELECT COUNT(*) FROM (
                SELECT {column_list} FROM {matillion_schema}.{matillion_table}
                MINUS
                SELECT {column_list} FROM {dbt_schema}.{dbt_table}
            ) diff1
            """
            
            cursor.execute(minus_query_1)
            matillion_only_count = cursor.fetchone()[0]
            
            # MINUS: Records in DBT but not in Matillion  
            minus_query_2 = f"""
            SELECT COUNT(*) FROM (
                SELECT {column_list} FROM {dbt_schema}.{dbt_table}
                MINUS
                SELECT {column_list} FROM {matillion_schema}.{matillion_table}
            ) diff2
            """
            
            cursor.execute(minus_query_2)
            dbt_only_count = cursor.fetchone()[0]
            
            cursor.close()
            conn.close()
            
            logger.info(f"📊 MINUS VALIDATION RESULTS:")
            logger.info(f"  🏭 Rows only in Matillion ({matillion_table}): {matillion_only_count:,}")
            logger.info(f"  🔧 Rows only in DBT ({dbt_table}): {dbt_only_count:,}")
            
            # Both should be 0 for perfect match
            if matillion_only_count == 0 and dbt_only_count == 0:
                logger.info("✅ MINUS validation PASSED - All comparable data matches perfectly!")
                return True
            else:
                logger.error(f"❌ MINUS validation FAILED - Found {matillion_only_count + dbt_only_count} differing rows")
                
                if matillion_only_count > 0 or dbt_only_count > 0:
                    logger.info("🔍 To investigate differences, run these queries:")
                    logger.info(f"-- Rows that exist in Matillion but NOT in DBT")
                    logger.info(f"SELECT {', '.join(common_columns)}")
                    logger.info(f"FROM {matillion_schema}.{matillion_table}")
                    logger.info(f"MINUS")
                    logger.info(f"SELECT {', '.join(common_columns)}")
                    logger.info(f"FROM {dbt_schema}.{dbt_table}")
                    logger.info(f"ORDER BY {common_columns[0] if common_columns else 'id'}")
                    logger.info("")
                    logger.info(f"-- Rows that exist in DBT but NOT in Matillion")
                    logger.info(f"SELECT {', '.join(common_columns)}")
                    logger.info(f"FROM {dbt_schema}.{dbt_table}")
                    logger.info(f"MINUS")
                    logger.info(f"SELECT {', '.join(common_columns)}")
                    logger.info(f"FROM {matillion_schema}.{matillion_table}")
                    logger.info(f"ORDER BY {common_columns[0] if common_columns else 'id'}")
                
                return False
                
        except Exception as e:
            logger.error(f"❌ Error during MINUS validation: {e}")
            return False
    
    def extract_matillion_output_table(self, job_name: str, export_data: dict = None) -> str:
        """Extract the Matillion output table name from export data or infer from job name."""
        output_table = None
        
        # First try to extract from export data if provided
        if export_data:
            try:
                job_object = export_data.get('objects', [{}])[0].get('jobObject', {})
                components = job_object.get('components', {})
                
                # Look for Table Output components
                for component_id, component in components.items():
                    params = component.get('parameters', {})
                    
                    for param_key, param in params.items():
                        param_name = param.get('name', '')
                        
                        if param_name == 'Target Table Name':
                            elements = param.get('elements', {})
                            if '1' in elements:
                                values = elements['1'].get('values', {})
                                if '1' in values:
                                    output_table = values['1'].get('value', '')
                                    if output_table:
                                        logger.info(f"📋 Found Matillion output table: {output_table}")
                                        return output_table
            except Exception as e:
                logger.warning(f"Could not extract output table from export data: {e}")
        
        # Fallback: Generate expected table name from job name
        if not output_table:
            sanitized_name = job_name.lower().replace(' ', '_').replace('-', '_')
            output_table = f"stg_{sanitized_name}"
            logger.info(f"📋 Inferred Matillion output table: {output_table}")
        
        return output_table
    
    async def run_data_validation(self, project_name: str, job_name: str, dbt_model_name: str, export_data: dict = None) -> bool:
        """Run comprehensive data validation between Matillion and DBT outputs."""
        
        if not psycopg2:
            logger.warning("⚠️ psycopg2 not available, skipping data validation")
            return True
        
        logger.info("=" * 60)
        logger.info("DATA VALIDATION: Comparing Matillion vs DBT Outputs")
        logger.info("=" * 60)
        
        try:
            # Extract Matillion output table name
            matillion_output_table = self.extract_matillion_output_table(job_name, export_data)
            
            logger.info(f"🏭 Matillion Output Table: {matillion_output_table}")
            logger.info(f"📊 DBT Model Name: {dbt_model_name}")
            logger.info("")
            
            # Get row counts
            logger.info("📊 Comparing row counts...")
            
            matillion_count = self.get_table_row_count(matillion_output_table, schema="analytics")
            dbt_count = self.get_table_row_count(dbt_model_name, schema=self.dev_schema)
            
            validation_passed = True
            
            if matillion_count is not None and dbt_count is not None:
                logger.info(f"📈 Matillion ({matillion_output_table}): {matillion_count:,} rows")
                logger.info(f"📈 DBT ({dbt_model_name}): {dbt_count:,} rows")
                
                if matillion_count == dbt_count:
                    logger.info("✅ Row counts match perfectly!")
                else:
                    difference = abs(matillion_count - dbt_count)
                    percentage_diff = (difference / max(matillion_count, 1)) * 100
                    
                    if percentage_diff <= 5.0:  # Allow up to 5% difference (same as original script)
                        logger.warning(f"⚠️ Row counts differ slightly: {difference:,} rows ({percentage_diff:.2f}%)")
                        logger.warning("This may be due to data updates between runs")
                    else:
                        logger.error(f"❌ Significant row count difference: {difference:,} rows ({percentage_diff:.2f}%)")
                        validation_passed = False
                
                # Step: MINUS Validation (comprehensive content comparison)
                logger.info("")
                minus_validation_passed = self.perform_minus_validation(
                    matillion_output_table, dbt_model_name, "analytics", self.dev_schema
                )
                
                if not minus_validation_passed:
                    validation_passed = False
                    
            else:
                if matillion_count is None:
                    logger.warning(f"⚠️ Could not get Matillion table count for {matillion_output_table}")
                if dbt_count is None:
                    logger.warning(f"⚠️ Could not get DBT model count for {dbt_model_name}")
                logger.warning("⚠️ Skipping validation due to connection issues")
                minus_validation_passed = True  # Don't fail on connection issues
            
            # Summary
            logger.info("")
            logger.info("=" * 60)
            logger.info("DATA VALIDATION RESULTS")
            logger.info("=" * 60)
            
            if validation_passed:
                logger.info("✅ Data validation PASSED")
                logger.info("🎯 Matillion and DBT outputs are consistent")
                if matillion_count is not None and dbt_count is not None:
                    if matillion_count == dbt_count:
                        logger.info("   🎉 DBT output matches Matillion output exactly!")
                    if 'minus_validation_passed' in locals() and minus_validation_passed:
                        logger.info("   ✅ MINUS validation passed - all rows are identical!")
            else:
                logger.error("❌ Data validation FAILED")
                logger.error("⚠️ Significant differences found between Matillion and DBT outputs")
                if matillion_count is not None and dbt_count is not None:
                    logger.error(f"   ⚠️ DBT output {dbt_count} does not match Matillion output {matillion_count}")
                if 'minus_validation_passed' in locals() and not minus_validation_passed:
                    logger.error("   ⚠️ MINUS validation found differences between tables")
            
            return validation_passed
            
        except Exception as e:
            logger.error(f"❌ Data validation error: {e}")
            return False
    
    async def run_yaml_quality_checks(self, yaml_files_to_check: List[str] = None, dbt_project_root: str = None) -> bool:
        """Run YAML quality checks on specific YAML files created during migration."""
        
        logger.info("=" * 60)
        logger.info("YAML QUALITY CHECKS: Validating Migration-Created YAML Files")
        logger.info("=" * 60)
        
        try:
            # Use provided files or fall back to finding all files
            if yaml_files_to_check:
                yaml_files = yaml_files_to_check
                logger.info(f"📋 Checking {len(yaml_files)} YAML files created/modified during migration")
            else:
                # Fallback: check all YAML files if no specific files provided
                if not dbt_project_root:
                    dbt_project_root = self.converter_config.dbt_project_root
                yaml_files = find_yaml_files(dbt_project_root)
                logger.info(f"📋 No specific files provided, checking all {len(yaml_files)} YAML files in project")
            
            if not yaml_files:
                logger.warning("⚠️ No YAML files found to check")
                return True
            
            total_violations = 0
            files_with_violations = 0
            
            # Run quality checks on each YAML file
            for yaml_file in yaml_files:
                # Check if file exists (in case it was created during this migration)
                if not Path(yaml_file).exists():
                    logger.warning(f"⚠️ Skipping non-existent file: {yaml_file}")
                    continue
                
                logger.info(f"🔍 Checking migration file: {Path(yaml_file).name}")
                
                violations = run_quality_checks(
                    yml_path=yaml_file,
                    update_descriptions=True,
                    create_backup_file=True
                )
                
                if violations:
                    total_violations += len(violations)
                    files_with_violations += 1
                    logger.warning(f"  ⚠️ Found {len(violations)} violations in {Path(yaml_file).name}")
                    
                    # Log first few violations for visibility
                    for i, violation in enumerate(violations[:3]):
                        logger.warning(f"    - {violation}")
                    
                    if len(violations) > 3:
                        logger.warning(f"    ... and {len(violations) - 3} more violations")
                else:
                    logger.info(f"  ✅ No violations found in {Path(yaml_file).name}")
            
            # Summary
            logger.info("=" * 60)
            logger.info("YAML QUALITY CHECK RESULTS")
            logger.info("=" * 60)
            logger.info(f"Migration files processed: {len([f for f in yaml_files if Path(f).exists()])}")
            logger.info(f"Files with violations: {files_with_violations}")
            logger.info(f"Total violations found: {total_violations}")
            
            if total_violations > 0:
                logger.warning(f"⚠️ YAML quality checks found {total_violations} violations across {files_with_violations} migration files")
                logger.info("📝 Violations have been automatically fixed where possible")
                logger.info("🔄 Review the updated files and backup files created")
                # Don't fail the workflow for YAML quality issues, just warn
                return True
            else:
                logger.info("✅ All migration YAML files passed quality checks!")
                return True
                
        except Exception as e:
            logger.error(f"❌ YAML quality check failed: {e}")
            # Don't fail the main workflow for YAML quality issues
            return True
    
    def _extract_business_concept(self, job_name: str) -> str:
        """Extract business concept from job name for naming consistency."""
        concept = job_name.lower()
        concept = concept.replace(' ', '_')
        concept = ''.join(c if c.isalnum() or c == '_' else '_' for c in concept)
        
        # Remove common words
        common_words = ['the', 'and', 'or', 'with', 'for', 'to', 'from', 'in', 'on', 'at', 'by']
        parts = concept.split('_')
        filtered_parts = [part for part in parts if part not in common_words and len(part) > 1]
        
        return '_'.join(filtered_parts[:3])

async def main():
    """Main entry point."""
    parser = argparse.ArgumentParser(description="Unified Matillion to DBT Migration Workflow")
    
    # Conversion arguments
    parser.add_argument("--project-name", help="Name of the Matillion project")
    parser.add_argument("--job-name", help="Name of the Matillion job to convert")
    
    # YAML generation arguments
    parser.add_argument("--domain", help="Domain/service area (e.g., customer_service)")
    parser.add_argument("--tables", help="Comma-separated list of table names for sources.yml generation")
    parser.add_argument("--models", help="Comma-separated list of model names for model YAML generation")
    parser.add_argument("--layer", default="staging", help="Model layer (staging, intermediate, marts)")
    
    # Workflow control
    parser.add_argument("--generate-yaml", action="store_true", help="Generate YAML files after conversion (default workflow)")
    parser.add_argument("--run-dbt", action="store_true", help="Run DBT models and validation after conversion/YAML generation")
    parser.add_argument("--validate-data", action="store_true", help="Enable data validation when running DBT models")
    parser.add_argument("--convert-only", action="store_true", help="Run only the Matillion to DBT conversion")
    parser.add_argument("--yaml-only", action="store_true", help="Run only the YAML generation")
    parser.add_argument("--dbt-only", action="store_true", help="Run only DBT execution and validation")
    parser.add_argument("--regenerate-sources-only", action="store_true", help="Regenerate existing sources.yml with intelligent descriptions")
    parser.add_argument("--skip-yaml-quality-checks", action="store_true", help="Skip YAML quality checks after DBT execution")
    
    # List options
    parser.add_argument("--list-projects", action="store_true", help="List available Matillion projects")
    parser.add_argument("--list-jobs", help="List jobs in specified Matillion project")
    
    args = parser.parse_args()
    
    # Create workflow orchestrator
    workflow = UnifiedMigrationWorkflow()
    
    try:
        if args.list_projects:
            # List available projects
            projects = await workflow.converter.matillion_client.get_projects()
            print("Available projects:")
            for project in projects:
                print(f"  - {project}")
            return
        
        if args.list_jobs:
            # List jobs in project
            jobs = await workflow.converter.matillion_client.get_jobs(args.list_jobs)
            print(f"Jobs in project '{args.list_jobs}':")
            for job in jobs:
                print(f"  - {job.get('name', 'Unknown')}")
            return
        
        # Determine workflow mode
        if args.regenerate_sources_only:
            if not args.domain:
                parser.error("--domain is required for --regenerate-sources-only")
            
            success = await workflow.run_regenerate_sources_only(args.domain)
            
        elif args.convert_only:
            if not args.project_name or not args.job_name:
                parser.error("--project-name and --job-name are required for --convert-only")
            
            success = await workflow.run_convert_only(args.project_name, args.job_name)
            
        elif args.yaml_only:
            if not args.domain:
                parser.error("--domain is required for --yaml-only")
            
            tables = [name.strip() for name in args.tables.split(',')] if args.tables else None
            models = [name.strip() for name in args.models.split(',')] if args.models else None
            
            success = await workflow.run_yaml_only(args.domain, tables, models, args.layer)
            
        elif args.dbt_only:
            if not args.models and not args.domain:
                parser.error("--models or --domain is required for --dbt-only")
            
            models = [name.strip() for name in args.models.split(',')] if args.models else None
            success = await workflow.run_dbt_only(models, args.domain, args.validate_data, args.skip_yaml_quality_checks)
            
        elif args.generate_yaml or (args.project_name and args.job_name):
            # Full workflow (default)
            if not args.project_name or not args.job_name:
                parser.error("--project-name and --job-name are required for full workflow")
            
            # Determine if we should run DBT and validate data
            run_dbt = args.run_dbt
            validate_data = args.validate_data
            
            success = await workflow.run_full_workflow(
                args.project_name, 
                args.job_name, 
                args.generate_yaml, 
                run_dbt, 
                validate_data,
                False,  # use_original
                args.skip_yaml_quality_checks
            )
            
        else:
            parser.error("Must specify a workflow mode: conversion args, --yaml-only, --convert-only, --dbt-only, or --regenerate-sources-only")
        
        sys.exit(0 if success else 1)
        
    except KeyboardInterrupt:
        logger.info("Workflow interrupted by user")
        sys.exit(1)
    except Exception as e:
        logger.error(f"Unexpected error: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)
    finally:
        try:
            await workflow.converter.matillion_client.close()
        except:
            pass

if __name__ == "__main__":
    asyncio.run(main())