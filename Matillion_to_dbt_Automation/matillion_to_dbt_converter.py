#!/usr/bin/env python3
"""
Matillion to DBT Model Converter
===============================

This script handles the conversion of Matillion ETL jobs to DBT models.
It focuses on:
- Exporting Matillion job configurations
- Converting Matillion JSON to DBT SQL models
- Creating staging and intermediate models following DBT layered architecture
- Generating proper DBT model structures without database introspection

Usage:
    python matillion_to_dbt_converter.py --job-name "Direct Book appointment" --project-name "Analytics"
"""

import asyncio
import json
import logging
import os
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List, Optional, Tuple
import argparse
import httpx
from datetime import datetime
from dotenv import load_dotenv

# Load environment variables from .env file
load_dotenv()

# Setup logging using environment variables
log_level = os.getenv("LOG_LEVEL", "INFO").upper()
log_file = os.getenv("LOG_FILE", "matillion_converter.log")

logging.basicConfig(
    level=getattr(logging, log_level),
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler(log_file),
        logging.StreamHandler(sys.stdout)
    ]
)
logger = logging.getLogger(__name__)

@dataclass
class ConverterConfig:
    """Configuration for the Matillion to DBT converter."""
    matillion_url: str
    matillion_user: str
    matillion_password: str
    dbt_project_root: str
    target_environment: str = "development"
    
    @classmethod
    def from_env(cls):
        """Create configuration from environment variables loaded from .env file."""
        # Validate required environment variables
        required_vars = ["MATILLION_URL", "MATILLION_USER", "MATILLION_PASSWORD"]
        missing_vars = [var for var in required_vars if not os.getenv(var)]
        
        if missing_vars:
            raise ValueError(f"Missing required environment variables: {', '.join(missing_vars)}. "
                           f"Please check your .env file.")
        
        return cls(
            matillion_url=os.getenv("MATILLION_URL"),
            matillion_user=os.getenv("MATILLION_USER"),
            matillion_password=os.getenv("MATILLION_PASSWORD"),
            dbt_project_root=os.getenv("DBT_PROJECT_ROOT", "./dbt"),
            target_environment=os.getenv("MATILLION_ENVIRONMENT", "development")
        )

class MatillionClient:
    """Enhanced Matillion client with export capabilities."""
    
    def __init__(self, config: ConverterConfig):
        self.config = config
        self.base_url = config.matillion_url.rstrip('/')
        auth = httpx.BasicAuth(config.matillion_user, config.matillion_password)
        self.client = httpx.AsyncClient(timeout=60.0, auth=auth)
    
    async def test_connection(self) -> bool:
        """Test connection to Matillion."""
        try:
            response = await self.client.get(f"{self.base_url}/")
            return response.status_code == 200
        except Exception as e:
            logger.error(f"Connection test failed: {e}")
            return False
    
    async def get_projects(self) -> List[str]:
        """Get list of projects."""
        try:
            response = await self.client.get(f"{self.base_url}/rest/v1/group/name/Kyruus/project")
            response.raise_for_status()
            projects = response.json()
            return projects if isinstance(projects, list) else []
        except Exception as e:
            logger.error(f"Failed to get projects: {e}")
            return []
    
    async def get_jobs(self, project_name: str) -> List[Dict]:
        """Get jobs in a project."""
        try:
            response = await self.client.get(f"{self.base_url}/rest/v1/group/name/Kyruus/project/name/{project_name}/version/name/default/job")
            response.raise_for_status()
            jobs = response.json()
            # Convert job names to dict format for consistency
            if isinstance(jobs, list):
                return [{'name': job} if isinstance(job, str) else job for job in jobs]
            return []
        except Exception as e:
            logger.error(f"Failed to get jobs for project {project_name}: {e}")
            return []
    
    async def export_job(self, project_name: str, job_name: str, group_name: str = "Kyruus", version_name: str = "default") -> Optional[Dict]:
        """Export a job's configuration as JSON using the correct API structure."""
        try:
            # Use the working endpoint format: /rest/v1/group/name/{group}/project/name/{project}/version/name/{version}/job/name/{job}/export
            endpoint = f"{self.base_url}/rest/v1/group/name/{group_name}/project/name/{project_name}/version/name/{version_name}/job/name/{job_name}/export"
            
            logger.info(f"Exporting job using endpoint: {endpoint}")
            
            # Set proper headers for JSON response
            headers = {
                'Accept': 'application/json',
                'Content-Type': 'application/json'
            }
            
            response = await self.client.get(endpoint, headers=headers)
            
            if response.status_code == 200:
                content_type = response.headers.get('content-type', '')
                if 'json' in content_type.lower():
                    job_data = response.json()
                    logger.info(f"✅ Successfully exported job '{job_name}'")
                    return job_data
                else:
                    logger.error(f"Export returned {content_type}, expected JSON")
                    return None
            else:
                logger.error(f"Export failed with status {response.status_code}: {response.text[:200]}")
                return None
            
        except Exception as e:
            logger.error(f"Failed to export job {job_name}: {e}")
            return None
    
    async def close(self):
        """Close the HTTP client."""
        await self.client.aclose()

class DBTModelGenerator:
    """DBT layered architecture generator from Matillion JSON following best practices."""
    
    def __init__(self, dbt_root: str):
        self.dbt_root = Path(dbt_root)
        
    async def convert_matillion_to_dbt_layers(self, job_json: Dict, job_name: str) -> Dict:
        """
        Convert Matillion job JSON to proper DBT layered architecture:
        1. Create staging models for each source table
        2. Create intermediate model for business logic
        3. Follow DBT naming conventions
        """
        logger.info(f"Converting Matillion job '{job_name}' to DBT layered architecture...")
        
        # Extract components from Matillion JSON
        job_object = job_json.get('objects', [{}])[0].get('jobObject', {})
        components = job_object.get('components', {})
        
        # Analyze job structure
        input_tables = []
        output_table = None
        
        # Parse components to understand the data flow and extract transformation logic
        transformation_logic = self._extract_transformation_logic(components)
        
        # Extract actual columns being used in Matillion with their source tables
        column_analysis = self._extract_actual_columns_from_matillion(components)
        actual_columns_used = list(column_analysis['columns'].keys()) if column_analysis['columns'] else []
        column_mappings = column_analysis['columns']
        join_conditions = column_analysis['joins']
        
        # Extract table components for column information
        table_components = self._extract_table_inputs(components)
        
        for component_id, component in components.items():
            params = component.get('parameters', {})
            
            # Look for input tables (Table Input components)
            for param in params.values():
                param_name = param.get('name', '')
                
                if param_name == 'Table Name':
                    # This is an input table
                    elements = param.get('elements', {})
                    if '1' in elements:
                        values = elements['1'].get('values', {})
                        if '1' in values:
                            table_name = values['1'].get('value', '')
                            if table_name and table_name not in input_tables:
                                input_tables.append(table_name)
                
                elif param_name == 'Target Table Name':
                    # This is the output table
                    elements = param.get('elements', {})
                    if '1' in elements:
                        values = elements['1'].get('values', {})
                        if '1' in values:
                            output_table = values['1'].get('value', '')
        
        # Determine domain from job name
        domain = self._determine_domain_from_job_name(job_name)
        
        # Store domain for use in other methods
        self._current_domain = domain
        
        # Create staging models for each input table with basic column structure
        staging_models = self._create_staging_models_with_basic_structure(input_tables, domain, table_components)
        
        # Create intermediate model for business logic with actual transformation logic
        intermediate_model = self._create_intermediate_model(job_name, input_tables, output_table, domain, transformation_logic, actual_columns_used, column_mappings, join_conditions, components)
        
        # Create basic sources config (table names only, no database introspection)
        sources_config = self._create_basic_sources_config(input_tables, domain)
        
        return {
            'staging_models': staging_models,
            'intermediate_model': intermediate_model,
            'sources_config': sources_config,
            'domain': domain,
            'original_job': job_name,
            'input_tables': input_tables,
            'output_table': output_table,
            'actual_columns_used': actual_columns_used
        }
    
    def _determine_domain_from_job_name(self, job_name: str) -> str:
        """Determine domain/service area from job name."""
        job_lower = job_name.lower()
        
        # Domain mapping based on common patterns
        domain_patterns = {
            'customer_service': ['customer', 'user', 'profile', 'account'],
            'appointment_service': ['appointment', 'booking', 'schedule'],
            'provider': ['provider', 'physician', 'doctor'],
            'availability': ['availability', 'slot', 'calendar'],
            'network': ['network', 'affiliation', 'contract'],
            'analytics': ['analytics', 'metrics', 'reporting']
        }
        
        for domain, keywords in domain_patterns.items():
            if any(keyword in job_lower for keyword in keywords):
                return domain
        
        return 'core'  # Default domain
    
    def _create_staging_models_with_basic_structure(self, input_tables: List[str], domain: str, table_components: Dict = None) -> List[Dict]:
        """Create staging models for each input table with basic structure (no database introspection)."""
        staging_models = []
        
        for table in input_tables:
            # Create staging model name following convention
            staging_name = f"stg_{domain}__{table.lower()}"
            
            # Get actual columns for this table from the extracted components
            actual_columns = []
            if table_components:
                for table_alias, table_info in table_components.items():
                    if table_info.get('original_name') == table:
                        actual_columns = table_info.get('columns', [])
                        break
            
            # Generate staging SQL with actual columns or select all
            sql_content = self._generate_staging_sql_dynamic(table, staging_name, actual_columns, domain)
            
            # Create basic column structure (no database descriptions)
            columns = self._get_basic_table_columns(actual_columns)
            
            staging_models.append({
                'name': staging_name,
                'sql_content': sql_content,
                'source_table': table,
                'layer': 'staging',
                'domain': domain,
                'description': f"Staging model for {table} - standardized column names and data types",
                'columns': columns,
                'actual_columns': actual_columns
            })
        
        return staging_models
    
    def _get_basic_table_columns(self, actual_columns: List[str]) -> List[Dict]:
        """Generate basic column definitions without database introspection."""
        if not actual_columns:
            return []
        
        columns = []
        for col_name in actual_columns:
            col_name_lower = col_name.lower()
            
            # Basic data type inference based on column name patterns
            if col_name_lower in ['id', 'provider_id', 'user_id', 'pm_id', 'pma_id']:
                data_type = 'varchar'
            elif col_name_lower in ['created_at', 'updated_at', 'loaded_at']:
                data_type = 'timestamp'
            elif col_name_lower in ['active', 'is_active']:
                data_type = 'boolean'
            else:
                data_type = 'varchar'
            
            columns.append({
                'name': col_name_lower,
                'description': f"The {col_name_lower.replace('_', ' ')} field",
                'data_type': data_type
            })
        
        return columns
    
    def _generate_staging_sql_dynamic(self, source_table: str, model_name: str, actual_columns: List[str], domain: str) -> str:
        """Generate SQL for staging model with actual columns from Matillion JSON."""
        
        # Generate source table name with src_ prefix
        source_name = f"src_{source_table.lower()}" if not source_table.lower().startswith('src_') else source_table.lower()
        
        sql_parts = [
            "with source as (",
            "",
            f"    select * from {{{{ source('{self._get_source_name(source_table)}', '{source_name}') }}}}",
            "",
            "),",
            "",
            "renamed as (",
            "",
            "    select"
        ]
        
        if actual_columns:
            # Use the actual columns from the Matillion JSON
            for i, col in enumerate(actual_columns):
                comma = "," if i < len(actual_columns) - 1 else ""
                sql_parts.append(f"        {col.lower()}{comma}")
        else:
            # If no actual columns found, select all
            sql_parts.append("        *")
        
        sql_parts.extend([
            "",
            "    from source",
            "",
            ")",
            "",
            "select * from renamed"
        ])
        
        return "\n".join(sql_parts)
    
    def _get_source_name(self, table_name: str) -> str:
        """Determine source name from existing sources file or use default."""
        
        # Try to get the domain first to locate the correct sources file
        domain = getattr(self, '_current_domain', 'core')
        
        # Construct the sources file path
        staging_dir = self.dbt_root / "models" / f"staging/{domain}"
        sources_file = staging_dir / f"_{domain}__sources.yml"
        
        # If sources file exists, read the existing source name
        if sources_file.exists():
            try:
                import yaml
                with open(sources_file, 'r') as f:
                    sources_data = yaml.safe_load(f) or {}
                
                # Get the first source name from existing file
                if 'sources' in sources_data and sources_data['sources']:
                    existing_source_name = sources_data['sources'][0].get('name', 'customer_service')
                    logger.info(f"Using existing source name '{existing_source_name}' from {sources_file}")
                    return existing_source_name
                    
            except Exception as e:
                logger.warning(f"Could not read existing sources file {sources_file}: {e}")
        
        # Default fallback - use domain name instead of 'src'
        logger.info(f"No existing sources file found, using default source name '{domain}'")
        return domain
    
    def _create_intermediate_model(self, job_name: str, input_tables: List[str], output_table: str, domain: str, transformation_logic: Dict = None, actual_columns_used: List[str] = None, column_mappings: Dict = None, join_conditions: List = None, components: Dict = None) -> Dict:
        """Create intermediate model with business logic."""
        
        # Generate intermediate model name
        business_concept = self._extract_business_concept_from_job_name(job_name)
        int_model_name = f"int_{domain}__{business_concept}"
        
        # Extract calculated columns from components
        calculated_columns = {}
        if components:
            calculator_data = self._extract_calculator_components(components)
            for calc in calculator_data:
                calculated_columns.update(calc.get('calculated_columns', {}))
        
        # Generate intermediate SQL with transformation logic using actual columns - use working logic from original
        if actual_columns_used and column_mappings:
            print(f"DEBUG: Branch 1 - Using provided mappings with {len(calculated_columns)} calculated columns")
            sql_content = self._generate_intermediate_sql_with_proper_joins_working(
                job_name, input_tables, int_model_name, domain, 
                actual_columns_used, column_mappings, join_conditions
            )
        elif actual_columns_used:
            # Extract column mappings for this path too
            if components:
                column_analysis = self._extract_actual_columns_from_matillion(components)
                extracted_column_mappings = column_analysis.get('column_mappings', {})
                extracted_join_conditions = column_analysis.get('join_conditions', [])
                
                if extracted_column_mappings:
                    print(f"DEBUG: Branch 2 - Using extracted column mappings: {len(extracted_column_mappings)} columns, {len(extracted_join_conditions)} joins, {len(calculated_columns)} calculated")
                    sql_content = self._generate_intermediate_sql_with_actual_columns(
                        job_name, input_tables, int_model_name, domain, 
                        extracted_column_mappings, extracted_join_conditions, calculated_columns
                    )
                else:
                    sql_content = self._generate_intermediate_sql_with_actual_columns(job_name, input_tables, int_model_name, domain, transformation_logic, actual_columns_used)
            else:
                sql_content = self._generate_intermediate_sql_with_actual_columns(job_name, input_tables, int_model_name, domain, transformation_logic, actual_columns_used)
        else:
            # Extract column mappings and joins from Matillion JSON
            column_analysis = self._extract_actual_columns_from_matillion(components)
            column_mappings = column_analysis.get('column_mappings', {})
            join_conditions = column_analysis.get('join_conditions', [])
            calculated_columns = column_analysis.get('calculated_columns', {})
            
            if column_mappings:
                print(f"Using extracted column mappings: {len(column_mappings)} columns, {len(join_conditions)} joins")
                sql_content = self._generate_intermediate_sql_with_actual_columns(
                    job_name, input_tables, int_model_name, domain, 
                    column_mappings, join_conditions, calculated_columns
                )
            else:
                print("No column mappings found, using basic SQL generation")
                sql_content = self._generate_intermediate_sql_basic(job_name, input_tables, int_model_name, domain, components)
        
        # Generate basic column information for intermediate model
        columns = self._get_basic_table_columns(actual_columns_used or [])
        
        return {
            'name': int_model_name,
            'sql_content': sql_content,
            'layer': 'intermediate',
            'domain': domain,
            'input_tables': input_tables,
            'output_table': output_table,
            'description': f"Intermediate model for {business_concept} - combines and transforms staging data with business logic",
            'columns': columns
        }
    
    def _extract_business_concept_from_job_name(self, job_name: str) -> str:
        """Extract business concept from job name for intermediate model naming."""
        # Clean and normalize job name
        concept = job_name.lower()
        concept = concept.replace(' ', '_')
        concept = ''.join(c if c.isalnum() or c == '_' else '_' for c in concept)
        
        # Remove common words
        common_words = ['the', 'and', 'or', 'with', 'for', 'to', 'from', 'in', 'on', 'at', 'by']
        parts = concept.split('_')
        filtered_parts = [part for part in parts if part not in common_words and len(part) > 1]
        
        return '_'.join(filtered_parts[:3])  # Limit to 3 key words
    
    def _generate_intermediate_sql_basic(self, job_name: str, input_tables: List[str], model_name: str, domain: str, components: Dict = None) -> str:
        """Generate basic SQL for intermediate model."""
        
        sql_parts = [
            f"{{# {model_name}.sql #}}",
            "{# ",
            f"    This dbt model was converted from the Matillion job:",
            f"    {job_name}. ",
            "#}",
            "{# created by DBT Migration Agent #}",
            "",
            "",
            "{{ config(",
            "  materialized='table'",
            ") }}"
        ]
        
        if len(input_tables) == 1:
            # Single table transformation
            staging_ref = f"stg_{domain}__{input_tables[0].lower()}"
            sql_parts.extend([
                "",
                f"with {staging_ref} as (",
                "    select",
                "        *",
                f"    from {{{{ ref('{staging_ref}') }}}}",
                "),",
                "",
                "final as (",
                "    select",
                "        *,",
                "        current_timestamp as loaded_at",
                f"    from {staging_ref}",
                ")",
                "",
                "select *",
                "from final"
            ])
        elif len(input_tables) > 1:
            # Multiple table joins - basic join
            staging_refs = [f"stg_{domain}__{table.lower()}" for table in input_tables]
            main_ref = staging_refs[0]
            
            sql_parts.extend([
                "",
                f"with {main_ref} as (",
                f"    select * from {{{{ ref('{main_ref}') }}}}",
                "),"
            ])
            
            for staging_ref in staging_refs[1:]:
                sql_parts.extend([
                    "",
                    f"{staging_ref} as (",
                    f"    select * from {{{{ ref('{staging_ref}') }}}}",
                    "),"
                ])
            
            sql_parts.extend([
                "",
                "final as (",
                "    select",
                f"        {main_ref}.*,",
                "        current_timestamp as loaded_at",
                f"    from {main_ref}",
                ")",
                "",
                "select *",
                "from final"
            ])
        else:
            # Handle jobs with no detected input tables (e.g., SQL Query components)
            # Try to extract actual SQL from components
            extracted_sql = self._extract_sql_from_components(components) if components else None
            
            if extracted_sql:
                # Convert Matillion SQL to DBT format
                dbt_sql = self._convert_matillion_sql_to_dbt(extracted_sql, model_name, domain)
                sql_parts.extend([
                    "",
                    dbt_sql
                ])
            else:
                # Fallback to placeholder if no SQL found
                sql_parts.extend([
                    "",
                    "-- TODO: This appears to be a SQL Query component or custom SQL",
                    "-- Please replace this placeholder with the actual SQL from the Matillion job",
                    "-- You can find the SQL in the Matillion job export or component configuration",
                    "",
                    "with source_data as (",
                    "    -- Add your source query here",
                    "    select",
                    "        'placeholder' as example_column,",
                    "        current_timestamp as loaded_at",
                    ")",
                    "",
                    "select *",
                    "from source_data"
                ])
        
        return "\n".join(sql_parts)
    
    def _create_basic_sources_config(self, input_tables: List[str], domain: str) -> Dict:
        """Create basic sources.yml configuration without database introspection."""
        
        tables = []
        for table in input_tables:
            source_table_name = table.lower()
            
            tables.append({
                'name': source_table_name,
                'description': f'Raw {source_table_name} data from source system'
                # Note: No columns section - will be added by YAML generator
            })
        
        return {
            'version': 2,
            'sources': [{
                'name': 'src',
                'description': f'Raw data for {domain} domain',
                'schema': 'analytics',
                'tables': tables
            }]
        }
    
    # Include the necessary extraction methods from the original file
    def _extract_transformation_logic(self, components: Dict) -> Dict:
        """Extract actual transformation logic from Matillion components."""
        transformations = {
            'joins': [],
            'filters': [],
            'selects': [],
            'aggregations': [],
            'calculations': []
        }
        
        for component_id, component in components.items():
            component_type = component.get('type', '')
            params = component.get('parameters', {})
            
            # Extract JOIN logic
            if 'join' in component_type.lower():
                join_info = self._extract_join_logic(params)
                if join_info:
                    transformations['joins'].append(join_info)
            
            # Extract SELECT/Calculator logic
            elif 'calculator' in component_type.lower() or 'select' in component_type.lower():
                calc_info = self._extract_calculation_logic(params)
                if calc_info:
                    transformations['calculations'].append(calc_info)
        
        return transformations
    
    def _extract_actual_columns_from_matillion(self, components: Dict) -> Dict:
        """Extract the actual columns and their source tables from Matillion components dynamically."""
        
        # Extract table inputs and their columns
        table_components = self._extract_table_inputs(components)
        
        # Extract join components with exact join conditions and output columns
        join_data = self._extract_join_component_data(components)
        
        # Extract calculator components for additional transformations
        calculator_data = self._extract_calculator_components(components)
        
        # Start with the column mappings from the main join component
        column_mappings = join_data.get('output_columns', {})
        join_conditions = join_data.get('join_conditions', [])
        
        # Collect calculated columns and ADD them to column_mappings for SQL generation
        calculated_columns = {}
        for calc in calculator_data:
            calc_cols = calc.get('calculated_columns', {})
            # Replace last_refreshed_on with loaded_at to match DBT standards
            for col_name, col_info in calc_cols.items():
                if col_name == 'last_refreshed_on':
                    # Rename to loaded_at for DBT standard
                    calculated_columns['loaded_at'] = col_info.copy()
                    calculated_columns['loaded_at']['source_column'] = 'loaded_at'
                else:
                    calculated_columns[col_name] = col_info
        
        # Add ALL calculated columns to column mappings so they get included in SQL generation
        for calc_col, calc_info in calculated_columns.items():
            column_mappings[calc_col] = calc_info
        
        logger.info(f"Dynamically extracted {len(column_mappings)} column mappings from Matillion components")
        logger.info(f"Found {len(join_conditions)} join conditions")
        logger.info(f"Found {len(calculated_columns)} calculated columns: {list(calculated_columns.keys())}")
        
        return {
            'columns': column_mappings,
            'joins': join_conditions,
            'calculated_columns': calculated_columns,
            'column_mappings': column_mappings,  # Keep old key for backward compatibility
            'join_conditions': join_conditions   # Keep old key for backward compatibility
        }
    
    def _extract_table_inputs(self, components: Dict) -> Dict:
        """Extract table input components and their columns."""
        table_inputs = {}
        
        for component_id, component in components.items():
            params = component.get('parameters', {})
            
            table_name = None
            columns = []
            
            for param_key, param in params.items():
                param_name = param.get('name', '')
                
                if param_name == 'Table Name':
                    elements = param.get('elements', {})
                    if '1' in elements and '1' in elements['1'].get('values', {}):
                        table_name = elements['1']['values']['1'].get('value', '')
                
                elif param_name == 'Column Names':
                    elements = param.get('elements', {})
                    for element_key, element in elements.items():
                        values = element.get('values', {})
                        if '1' in values:
                            col_name = values['1'].get('value', '')
                            if col_name:
                                columns.append(col_name.lower())
            
            if table_name:
                table_alias = table_name.replace('src_custsvc_', '').replace('src_', '')
                table_inputs[table_alias] = {
                    'original_name': table_name,
                    'columns': columns,
                    'component_id': component_id
                }
        
        return table_inputs
    
    def _extract_join_component_data(self, components: Dict) -> Dict:
        """Extract join component data including join expressions and output columns."""
        join_data = {
            'output_columns': {},
            'join_conditions': []
        }
        
        for component_id, component in components.items():
            params = component.get('parameters', {})
            
            # Look for join components (typically have "Join Expressions", "Joins", and "Output Columns")
            join_expressions_found = False
            joins_found = False
            output_columns_found = False
            
            # First, collect the join table mappings from "Joins" parameter
            join_table_mapping = {}  # Maps slot number to (table_name, alias)
            
            for param_key, param in params.items():
                param_name = param.get('name', '')
                
                if param_name == 'Joins':
                    joins_found = True
                    elements = param.get('elements', {})
                    for element_key, element in elements.items():
                        values = element.get('values', {})
                        if '1' in values and '2' in values:
                            table_name = values['1'].get('value', '')  # e.g., "src_custsvc_user_metadata"
                            table_alias = values['2'].get('value', '')  # e.g., "user_metadata"
                            join_table_mapping[element_key] = {
                                'table_name': table_name,
                                'table_alias': table_alias
                            }
                
                elif param_name == 'Join Expressions':
                    join_expressions_found = True
                    # Parse join expressions with proper table mapping
                    elements = param.get('elements', {})
                    for element_key, element in elements.items():
                        values = element.get('values', {})
                        if '1' in values and '2' in values:
                            join_expr = values['1'].get('value', '')
                            join_name = values['2'].get('value', '')
                            
                            # Parse join expression like "users"."id"="user_metadata"."user_id"
                            if '=' in join_expr:
                                left_part, right_part = join_expr.split('=', 1)
                                
                                # Extract table.column from "table"."column" format
                                left_match = left_part.strip().replace('"', '').split('.')
                                right_match = right_part.strip().replace('"', '').split('.')
                                
                                if len(left_match) == 2 and len(right_match) == 2:
                                    # Get the actual table being joined from the mapping
                                    joined_table_info = join_table_mapping.get(element_key, {})
                                    joined_table_name = joined_table_info.get('table_name', '')
                                    joined_table_alias = joined_table_info.get('table_alias', '')
                                    
                                    join_data['join_conditions'].append({
                                        'left_table': left_match[0],
                                        'left_column': left_match[1],
                                        'right_table': right_match[0],
                                        'right_column': right_match[1],
                                        'join_name': join_name,
                                        'joined_table_name': joined_table_name,  # The actual table being joined
                                        'joined_table_alias': joined_table_alias  # The alias for that table
                                    })
                
                elif param_name == 'Output Columns':
                    output_columns_found = True
                    # Parse output columns mapping
                    elements = param.get('elements', {})
                    for element_key, element in elements.items():
                        values = element.get('values', {})
                        if '1' in values and '2' in values:
                            source_col = values['1'].get('value', '')  # e.g., "users.id"
                            target_col = values['2'].get('value', '')  # e.g., "id"
                            
                            if source_col and target_col:
                                # Parse source_col to get table and column
                                if '.' in source_col:
                                    source_table, source_column = source_col.split('.', 1)
                                    join_data['output_columns'][target_col.lower()] = {
                                        'source_table': source_table,
                                        'source_column': source_column.lower()
                                    }
                                else:
                                    # If no table prefix, assume it's from main table
                                    join_data['output_columns'][target_col.lower()] = {
                                        'source_table': 'main',
                                        'source_column': source_col.lower()
                                    }
            
            # If this component has both join expressions and output columns, it's our main join component
            if join_expressions_found and output_columns_found:
                print(f"Found main join component {component_id} with {len(join_data['join_conditions'])} joins and {len(join_data['output_columns'])} output columns")
                break
        
        return join_data
    
    def _extract_calculator_components(self, components: Dict) -> List[Dict]:
        """Extract calculator components and their transformation logic."""
        calculator_components = []
        
        for component_id, component in components.items():
            params = component.get('parameters', {})
            
            # Look for Calculator components (have "Calculations" parameter)
            for param_key, param in params.items():
                param_name = param.get('name', '')
                
                if param_name == 'Calculations':
                    calc_data = {
                        'component_id': component_id,
                        'component_name': '',
                        'calculated_columns': {}
                    }
                    
                    # Get component name
                    for other_param_key, other_param in params.items():
                        if other_param.get('name') == 'Name':
                            elements = other_param.get('elements', {})
                            if '1' in elements and '1' in elements['1'].get('values', {}):
                                calc_data['component_name'] = elements['1']['values']['1'].get('value', '')
                    
                    # Parse calculation expressions
                    elements = param.get('elements', {})
                    for element_key, element in elements.items():
                        values = element.get('values', {})
                        if '1' in values and '2' in values:
                            calc_expr = values['1'].get('value', '')  # The calculation expression
                            calc_alias = values['2'].get('value', '') # The output column name
                            
                            if calc_expr and calc_alias:
                                # Store the calculated field
                                calc_data['calculated_columns'][calc_alias.lower()] = {
                                    'expression': calc_expr,
                                    'source_table': 'calculated',
                                    'source_column': calc_alias.lower(),
                                    'calculation_type': 'expression'
                                }
                                
                                print(f"Found calculated field: {calc_alias} = {calc_expr[:100]}...")
                    
                    if calc_data['calculated_columns']:
                        calculator_components.append(calc_data)
                    
                    break  # Found calculations for this component
        
        print(f"Found {len(calculator_components)} calculator components")
        return calculator_components
    
    def _extract_join_logic(self, params: Dict) -> Dict:
        """Extract JOIN conditions from Matillion JOIN component."""
        return None  # Simplified for this converter
    
    def _extract_calculation_logic(self, params: Dict) -> Dict:
        """Extract calculation/transformation logic."""
        return None  # Simplified for this converter
    
    def _extract_sql_from_components(self, components: Dict) -> Optional[str]:
        """Extract SQL from SQL Query components in Matillion job."""
        sql_queries = []
        component_names = []
        
        for component_id, component in components.items():
            params = component.get('parameters', {})
            
            # Look for SQL Query parameters
            for param_key, param in params.items():
                param_name = param.get('name', '')
                
                if param_name == 'SQL Query':
                    # Extract SQL content
                    elements = param.get('elements', {})
                    if '1' in elements:
                        values = elements['1'].get('values', {})
                        if '1' in values:
                            sql_content = values['1'].get('value', '')
                            if sql_content:
                                sql_queries.append(sql_content.strip())
                
                elif param_name == 'Name':
                    # Extract component name for context
                    elements = param.get('elements', {})
                    if '1' in elements:
                        values = elements['1'].get('values', {})
                        if '1' in values:
                            component_name = values['1'].get('value', '')
                            if component_name:
                                component_names.append(component_name)
        
        if sql_queries:
            # For jobs with multiple SQL components, we'll take the main query
            # The main query is usually the one that joins all other components
            main_sql = None
            
            # Look for the final component that combines everything
            # Usually has the most complex SQL with joins or references to other components
            for i, sql in enumerate(sql_queries):
                if '($T{' in sql or 'from (' in sql.lower() or len(sql) > 1000:
                    main_sql = sql
                    break
            
            # If no main query found, use the longest/most complex SQL
            if not main_sql and sql_queries:
                main_sql = max(sql_queries, key=len)
            
            return main_sql
        
        return None
    
    def _convert_matillion_sql_to_dbt(self, matillion_sql: str, model_name: str, domain: str) -> str:
        """Convert Matillion SQL to DBT-compatible format."""
        
        # Basic conversions for common Matillion patterns
        dbt_sql = matillion_sql
        
        # Replace Matillion variable references with DBT syntax
        dbt_sql = dbt_sql.replace('${env_name}', '{{ var("env_name") }}')
        dbt_sql = dbt_sql.replace('${customer}', '{{ var("customer") }}')
        
        # Replace table references with DBT source references
        # Pattern: schema.table_name -> {{ source('schema', 'table_name') }}
        import re
        
        # Find table references like ${env_name}.analytics.table_name
        table_pattern = r'\$\{env_name\}\.([a-zA-Z_]+)\.([a-zA-Z_][a-zA-Z0-9_]*)'
        def replace_table_ref(match):
            schema = match.group(1)
            table = match.group(2)
            return f"{{{{ source('{schema}', '{table}') }}}}"
        
        dbt_sql = re.sub(table_pattern, replace_table_ref, dbt_sql)
        
        # Handle ($T{component_name}) references - these reference other components
        # For now, we'll convert them to comments as they need manual intervention
        component_ref_pattern = r'\(\$T\{([^}]+)\}\)'
        def replace_component_ref(match):
            component_name = match.group(1)
            return f"-- TODO: Replace with actual reference to {component_name} component"
        
        dbt_sql = re.sub(component_ref_pattern, replace_component_ref, dbt_sql)
        
        # Add DBT header
        dbt_formatted = [
            f"{{# {model_name}.sql #}}",
            "{# ",
            f"    This dbt model was converted from Matillion SQL Query component.",
            f"    Original SQL has been converted to DBT format with source references.",
            "#}",
            "{# created by DBT Migration Agent #}",
            "",
            "",
            "{{ config(",
            "  materialized='table'",
            ") }}",
            "",
            dbt_sql.strip()
        ]
        
        return "\n".join(dbt_formatted)
    
    # Include the proper join generation methods
    def _generate_intermediate_sql_with_actual_columns(self, job_name: str, input_tables: List[str], model_name: str, domain: str, column_mappings: Dict, join_conditions: List[Dict], calculated_columns: Dict = None) -> str:
        """Generate SQL for intermediate model using actual columns and joins from Matillion."""
        
        sql_parts = [
            f"{{# {model_name}.sql #}}",
            "{# ",
            f"    This dbt model was converted from the Matillion job:",
            f"    {job_name}. ",
            "#}",
            "{# created by DBT Migration Agent #}",
            "",
            "",
            "{{ config(",
            "  materialized='table'",
            ") }}"
        ]
        
        # Create staging table CTEs - use full table names to match actual staging models
        staging_refs = [f"stg_{domain}__{table.lower()}" for table in input_tables]
        
        # Add the first CTE with "with"
        if staging_refs:
            sql_parts.extend([
                "",
                f"with {staging_refs[0]} as (",
                f"    select * from {{{{ ref('{staging_refs[0]}') }}}}",
                "),"
            ])
            
            # Add remaining CTEs without "with"
            for staging_ref in staging_refs[1:]:
                sql_parts.extend([
                    "",
                    f"{staging_ref} as (",
                    f"    select * from {{{{ ref('{staging_ref}') }}}}",
                    "),"
                ])
        
        # Create joined CTE with joins and column selection
        sql_parts.extend([
            "",
            "joined as (",
            "    select"
        ])
        
        # Add columns based on the extracted mappings
        column_lines = []
        
        # Map table aliases to staging reference names
        table_alias_map = {}
        main_table_name = input_tables[0] if input_tables else ''
        
        # Dynamically find the main table alias from join conditions
        main_table_alias = 'users'  # Default fallback
        if join_conditions:
            # Get the main table alias from the first join condition
            first_join = join_conditions[0]
            main_table_alias = first_join.get('left_table', 'users')
        
        table_alias_map[main_table_alias] = f"stg_{domain}__{main_table_name.lower()}"
        print(f"Main table alias: '{main_table_alias}' -> {table_alias_map[main_table_alias]}")
        
        # Map other table aliases based on join conditions
        for join_cond in join_conditions:
            joined_table_name = join_cond.get('joined_table_name', '')
            joined_table_alias = join_cond.get('joined_table_alias', '')
            if joined_table_name and joined_table_alias:
                # Use the full table name as it appears in staging models (with src_ prefix)
                staging_name = f"stg_{domain}__{joined_table_name.lower()}"
                table_alias_map[joined_table_alias] = staging_name
                print(f"Mapping alias '{joined_table_alias}' to staging table '{staging_name}'")
        
        # Generate column selections based on output columns (excluding calculated ones)
        calculated_column_names = set(calculated_columns.keys()) if calculated_columns else set()
        print(f"DEBUG: Processing {len(column_mappings)} column mappings, {len(calculated_columns)} calculated columns")
        print(f"DEBUG: Calculated column names: {calculated_column_names}")
        
        for target_col, source_info in column_mappings.items():
            source_table = source_info.get('source_table', '')
            source_column = source_info.get('source_column', '')
            
            print(f"DEBUG: Processing column {target_col}: source_table={source_table}, source_column={source_column}")
            
            # Skip if this is a calculated column (source_table is 'calculated') - we'll handle these separately
            if source_table == 'calculated':
                print(f"DEBUG: Skipping calculated column {target_col}")
                continue
            
            if source_table in table_alias_map:
                staging_ref = table_alias_map[source_table]
                column_lines.append(f"        {staging_ref}.{source_column}")
                print(f"DEBUG: Added regular column: {staging_ref}.{source_column}")
            else:
                # Fallback to main table if mapping not found
                main_ref = table_alias_map.get(main_table_alias, staging_refs[0] if staging_refs else 'main')
                column_lines.append(f"        {main_ref}.{source_column}")
                print(f"DEBUG: Added fallback column: {main_ref}.{source_column}")
        
        # Add calculated columns with their expressions
        if calculated_columns:
            print(f"DEBUG: Adding {len(calculated_columns)} calculated columns")
            for calc_col, calc_info in calculated_columns.items():
                expression = calc_info.get('expression', '')
                if expression:
                    # Clean up the expression for DBT - replace table references with staging model references
                    clean_expr = self._clean_calculated_expression(expression, table_alias_map, main_table_alias)
                    column_lines.append(f"        {clean_expr} as {calc_col}")
                    print(f"DEBUG: Added calculated column: {clean_expr} as {calc_col}")
        
        # Only add loaded_at if it wasn't already added as a calculated column
        if not calculated_columns or 'loaded_at' not in calculated_columns:
            column_lines.append("        current_timestamp as loaded_at")
            print("DEBUG: Added default loaded_at column")
        
        # Join the column lines
        sql_parts.append(",\n".join(column_lines))
        
        # Add FROM and JOINs
        main_table_ref = table_alias_map.get(main_table_alias, staging_refs[0] if staging_refs else 'main')
        sql_parts.extend([
            f"    from {main_table_ref}"
        ])
        
        # Add JOIN clauses
        for join_cond in join_conditions:
            left_table = join_cond.get('left_table', '')
            left_column = join_cond.get('left_column', '')
            right_table = join_cond.get('right_table', '')
            right_column = join_cond.get('right_column', '')
            joined_table_alias = join_cond.get('joined_table_alias', '')
            
            if joined_table_alias in table_alias_map:
                joined_staging_ref = table_alias_map[joined_table_alias]
                left_staging_ref = table_alias_map.get(left_table, main_table_ref)
                right_staging_ref = table_alias_map.get(right_table, joined_staging_ref)
                
                print(f"JOIN: {left_staging_ref}.{left_column} = {right_staging_ref}.{right_column}")
                
                sql_parts.extend([
                    f"    left join {joined_staging_ref}",
                    f"        on {left_staging_ref}.{left_column} = {right_staging_ref}.{right_column}"
                ])
        
        # Close joined CTE
        sql_parts.extend([
            "),"
        ])
        
        # Create final CTE with clean column names
        sql_parts.extend([
            "",
            "final as (",
            "    select"
        ])
        
        # Add clean column names (without table prefixes), excluding calculated columns with calculated source_table
        calculated_column_names = set(calculated_columns.keys()) if calculated_columns else set()
        final_column_lines = []
        
        # Collect all columns that should be in the final CTE
        all_final_columns = set()
        
        # Add regular columns (non-calculated)
        for target_col, source_info in column_mappings.items():
            source_table = source_info.get('source_table', '')
            # Include column if it's not from a calculated source
            if source_table != 'calculated':
                all_final_columns.add(target_col)
        
        # Add calculated columns
        if calculated_columns:
            for calc_col in calculated_columns.keys():
                all_final_columns.add(calc_col)
        
        # Ensure loaded_at is included if not already present
        if 'loaded_at' not in all_final_columns:
            all_final_columns.add('loaded_at')
        
        # Sort and create final column lines
        for col in sorted(all_final_columns):
            final_column_lines.append(f"        {col}")
        
        sql_parts.append(",\n".join(final_column_lines))
        sql_parts.extend([
            "    from joined"
        ])
        
        sql_parts.extend([
            ")",
            "",
            "select *",
            "from final"
        ])
        
        return "\n".join(sql_parts)
    
    def _clean_calculated_expression(self, expression: str, table_alias_map: Dict, main_table_alias: str) -> str:
        """Clean calculated expressions to work with DBT staging model references."""
        
        # Handle different expression types
        if 'current_timestamp' in expression.lower():
            # Simple timestamp expressions
            return 'current_timestamp'
        
        # Complex expressions like the is_kyruus_user calculation
        clean_expr = expression
        
        # Replace table alias references with staging model references
        for alias, staging_ref in table_alias_map.items():
            if alias in clean_expr:
                # Replace table alias with staging reference in the expression
                # Handle patterns like "users.email" -> "stg_customer_service__src_custsvc_users.email"
                clean_expr = clean_expr.replace(f'{alias}.', f'{staging_ref}.')
        
        # If no table aliases found, assume it references main table columns directly
        if '.' not in clean_expr and main_table_alias in table_alias_map:
            main_staging_ref = table_alias_map[main_table_alias]
            # Add table reference for column names that don't have one
            import re
            # Find column references that don't have table prefixes
            column_pattern = r'\b(email|customer_code|user_type)\b'
            clean_expr = re.sub(column_pattern, f'{main_staging_ref}.\\1', clean_expr)
        
        return clean_expr
    
    def _generate_intermediate_sql_with_proper_joins_working(self, job_name: str, input_tables: List[str], model_name: str, domain: str, actual_columns: List[str], column_mappings: Dict, join_conditions: List) -> str:
        """Generate SQL for intermediate model using proper Matillion column mappings and joins - COPIED FROM WORKING ORIGINAL."""
        
        # Map Matillion table aliases to DBT staging table references
        table_alias_map = {}
        staging_refs = []
        
        # Create mapping from Matillion aliases to DBT staging references
        for table in input_tables:
            staging_ref = f"stg_{domain}__{table.lower()}"
            staging_refs.append(staging_ref)
            
            # Try to match table names (remove src_ prefix if present)
            clean_table = table.replace('src_custsvc_', '').replace('src_', '')
            
            # Common alias mappings based on your Matillion SQL
            if 'users' in clean_table and 'metadata' not in clean_table and 'legacy' not in clean_table:
                table_alias_map['users'] = staging_ref
            elif 'user_metadata' in clean_table:
                table_alias_map['user_metadata'] = staging_ref
            elif 'group_options' in clean_table:
                table_alias_map['group_options'] = staging_ref
            elif 'deployment_setting' in clean_table:
                table_alias_map['deployment_setting_options'] = staging_ref
            elif 'user_legacy_mapping' in clean_table:
                table_alias_map['user_legacy_mapping'] = staging_ref
        
        sql_parts = [
            f"{{# {model_name}.sql #}}",
            "{# ",
            f"    This dbt model was converted from the Matillion job:",
            f"    {job_name} - replicating exact column selections and joins. ",
            "#}",
            "{# created by DBT Migration Agent #}",
            "",
            "",
            "{{ config(",
            "  materialized='table'",
            ") }}",
            "",
            "with"
        ]
        
        # Create CTEs for each staging table - use full table names as CTE names
        table_to_staging_ref = {}
        for i, table in enumerate(input_tables):
            if i > 0:
                sql_parts.append("")
            
            staging_ref = f"stg_{domain}__{table.lower()}"
            table_to_staging_ref[table] = staging_ref  # Store mapping for later use
            
            sql_parts.extend([
                f"{staging_ref} as (",
                f"    select * from {{{{ ref('{staging_ref}') }}}}",
                "),"
            ])
        
        # Main business logic CTE with proper column selection based on Matillion
        main_cte_name = job_name.lower().replace(' ', '_').replace('-', '_')
        main_cte_name = ''.join(c if c.isalnum() or c == '_' else '_' for c in main_cte_name)
        
        sql_parts.extend([
            "",
            f"{main_cte_name} as (",
            "    select"
        ])
        
        # Add columns with proper table qualification based on Matillion mappings
        for i, col_name in enumerate(actual_columns):
            comma = "," if i < len(actual_columns) - 1 else ""
            
            # Check if this is a calculated field
            is_calculated = False
            for calc_mapping in column_mappings.values():
                if isinstance(calc_mapping, dict) and calc_mapping.get('source_table') == 'calculated' and calc_mapping.get('source_column') == col_name:
                    # This is a calculated field - use the expression directly
                    calc_expr = calc_mapping.get('expression', col_name)
                    
                    # Rename last_refreshed_on to loaded_at for calculated fields
                    output_col_name = 'loaded_at' if col_name == 'last_refreshed_on' else col_name
                    
                    # For complex expressions, add proper formatting and alias
                    if len(calc_expr) > 50:  # Multi-line expression
                        sql_parts.extend([
                            "        (",
                            f"            {calc_expr}",
                            f"        ) as {output_col_name}{comma}"
                        ])
                    else:
                        sql_parts.append(f"        {calc_expr} as {output_col_name}{comma}")
                    is_calculated = True
                    break
            
            if not is_calculated:
                # Find the source table for this column from column_mappings
                if col_name in column_mappings and isinstance(column_mappings[col_name], dict):
                    source_table_alias = column_mappings[col_name]['source_table']  # e.g., "users"
                    source_column = column_mappings[col_name]['source_column']
                    
                    # Map Matillion alias to actual table name 
                    actual_table_name = input_tables[0]  # Default to main table
                    for table in input_tables:
                        if source_table_alias == 'users' and 'users' in table and 'metadata' not in table and 'legacy' not in table:
                            actual_table_name = table
                        elif source_table_alias == 'user_metadata' and 'user_metadata' in table:
                            actual_table_name = table
                        elif source_table_alias == 'group_options' and 'group_options' in table:
                            actual_table_name = table
                        elif source_table_alias == 'deployment_setting_options' and 'deployment_setting' in table:
                            actual_table_name = table
                        elif source_table_alias == 'user_legacy_mapping' and 'user_legacy_mapping' in table:
                            actual_table_name = table
                    
                    # Use the full staging reference name instead of short table name
                    actual_staging_ref = table_to_staging_ref.get(actual_table_name, actual_table_name)
                    sql_parts.append(f"        {actual_staging_ref}.{source_column} as {col_name}{comma}")
                else:
                    # Fallback - use main table (first input table) with full staging reference
                    main_staging_ref = table_to_staging_ref.get(input_tables[0], input_tables[0])
                    sql_parts.append(f"        {main_staging_ref}.{col_name} as {col_name}{comma}")
        
        # Use full staging reference for FROM clause
        main_staging_ref = table_to_staging_ref.get(input_tables[0], input_tables[0])
        sql_parts.extend([
            "",
            f"    from {main_staging_ref}"
        ])
        
        # Add proper JOIN conditions based on extracted join_conditions
        for join in join_conditions:
            left_table = join['left_table']  # e.g., "users", "deployment_setting_options"
            right_table = join['right_table']  # e.g., "user_metadata" 
            left_col = join['left_column']
            right_col = join['right_column']
            joined_table_name = join.get('joined_table_name', '')  # The actual table being joined from "Joins" parameter
            
            # Map Matillion aliases to staging reference names
            def get_staging_ref_for_alias(alias):
                if alias == 'users':
                    table = input_tables[0]  # Main table (src_custsvc_users)
                    return table_to_staging_ref.get(table, table)
                for table in input_tables:
                    if alias == 'user_metadata' and 'user_metadata' in table:
                        return table_to_staging_ref.get(table, table)
                    elif alias == 'group_options' and 'group_options' in table:
                        return table_to_staging_ref.get(table, table)
                    elif alias == 'deployment_setting_options' and 'deployment_setting' in table:
                        return table_to_staging_ref.get(table, table)
                    elif alias == 'user_legacy_mapping' and 'user_legacy_mapping' in table:
                        return table_to_staging_ref.get(table, table)
                return alias  # Fallback
            
            left_cte_name = get_staging_ref_for_alias(left_table)
            right_cte_name = get_staging_ref_for_alias(right_table)
            
            # IMPORTANT: The table being joined should be the one from joined_table_name
            # This tells us which table is actually being added to the join
            if joined_table_name:
                # Convert joined_table_name to staging reference if needed
                actual_joined_table = table_to_staging_ref.get(joined_table_name, joined_table_name)
                sql_parts.extend([
                    f"    left join {actual_joined_table}",
                    "        on",
                    f"            {left_cte_name}.{left_col} = {right_cte_name}.{right_col}"
                ])
            else:
                # Fallback to original logic
                sql_parts.extend([
                    f"    left join {right_cte_name}",
                    "        on", 
                    f"            {left_cte_name}.{left_col} = {right_cte_name}.{right_col}"
                ])
        
        sql_parts.extend([
            "),",
            "",
            "final as (",
            "    select",
        ])
        
        # Add all columns to final CTE (excluding loaded_at and last_refreshed_on if they're already in actual_columns)
        columns_for_final = [col for col in actual_columns if col not in ['loaded_at', 'last_refreshed_on']]
        for i, col_name in enumerate(columns_for_final):
            # Replace last_refreshed_on with loaded_at in final select
            if col_name == 'last_refreshed_on':
                sql_parts.append("        loaded_at,")
            else:
                sql_parts.append(f"        {col_name},")
        
        # Always add loaded_at at the end (either from existing column or current_timestamp)
        if 'loaded_at' in actual_columns or 'last_refreshed_on' in actual_columns:
            sql_parts.append("        loaded_at")
        else:
            sql_parts.append("        current_timestamp as loaded_at")
        
        sql_parts.extend([
            f"    from {main_cte_name}",
            ")",
            "",
            "select *",
            "from final"
        ])
        
        return "\n".join(sql_parts)

    def _generate_intermediate_sql_with_proper_joins(self, job_name: str, input_tables: List[str], model_name: str, domain: str, actual_columns: List[str], column_mappings: Dict, join_conditions: List) -> str:
        """Generate SQL for intermediate model using proper Matillion column mappings and joins."""
        # Use the enhanced method with actual column mappings and joins
        calculated_columns = {}  # Add empty calculated columns dict for this method
        return self._generate_intermediate_sql_with_actual_columns(
            job_name, input_tables, model_name, domain, 
            column_mappings, join_conditions, calculated_columns
        )

class ModelFileCreator:
    """Creates DBT model files without YAML generation."""
    
    def __init__(self, dbt_root: str):
        self.dbt_root = Path(dbt_root)
        self.models_dir = self.dbt_root / "models"
        
    async def create_model_files(self, layer_data: Dict) -> Dict[str, Path]:
        """Create DBT SQL model files only (no YAML files)."""
        
        created_files = {}
        domain = layer_data['domain']
        
        # Create staging models
        for staging_model in layer_data['staging_models']:
            sql_file = await self._create_model_sql_file(
                staging_model['name'], 
                staging_model['sql_content'], 
                staging_model,
                'staging'
            )
            created_files[f"staging_{staging_model['name']}"] = sql_file
        
        # Create intermediate model
        int_model = layer_data['intermediate_model']
        sql_file = await self._create_model_sql_file(
            int_model['name'],
            int_model['sql_content'], 
            int_model,
            'intermediate'
        )
        created_files[f"intermediate_{int_model['name']}"] = sql_file
        
        return created_files
    
    async def _create_model_sql_file(self, model_name: str, sql_content: str, metadata: Dict, layer: str) -> Path:
        """Create DBT model SQL file only."""
        
        # Use the layer and domain from metadata
        domain = metadata.get('domain', 'core')
        model_subdir = f"{layer}/{domain}"
        model_dir = self.models_dir / model_subdir
        model_dir.mkdir(parents=True, exist_ok=True)
        
        # Create SQL file
        sql_filename = f"{model_name}.sql"
        sql_file = model_dir / sql_filename
        with open(sql_file, 'w') as f:
            f.write(sql_content)
        
        logger.info(f"Created DBT model SQL file: {sql_file}")
        return sql_file

class MatillionToDBTConverter:
    """Main orchestrator for Matillion to DBT conversion (without database introspection)."""
    
    def __init__(self, config: ConverterConfig):
        self.config = config
        self.matillion_client = MatillionClient(config)
        self.dbt_generator = DBTModelGenerator(config.dbt_project_root)
        self.file_creator = ModelFileCreator(config.dbt_project_root)
        
    async def convert_job(self, project_name: str, job_name: str) -> bool:
        """Execute complete conversion for a single job."""
        
        logger.info(f"Starting conversion for job '{job_name}' in project '{project_name}'")
        
        try:
            # Step 1: Test connection
            if not await self.matillion_client.test_connection():
                logger.error("Failed to connect to Matillion")
                return False
            
            # Step 2: Export job
            logger.info("Exporting Matillion job...")
            job_json = await self.matillion_client.export_job(project_name, job_name, group_name="Kyruus", version_name="default")
            if not job_json:
                logger.error(f"Failed to export job {job_name}")
                return False
            
            # Save exported JSON for reference
            export_file = Path(f"{job_name.replace(' ', '_')}_export.json")
            with open(export_file, 'w') as f:
                json.dump(job_json, f, indent=2)
            logger.info(f"Saved job export to {export_file}")
            
            # Step 3: Convert to DBT layered architecture
            logger.info("Converting to DBT layered architecture...")
            layer_data = await self.dbt_generator.convert_matillion_to_dbt_layers(job_json, job_name)
            
            # Step 4: Create DBT model files (SQL only)
            logger.info("Creating DBT model files...")
            created_files = await self.file_creator.create_model_files(layer_data)
            
            # Step 5: Save conversion metadata
            metadata_file = Path(f"{job_name.replace(' ', '_')}_conversion_metadata.json")
            conversion_metadata = {
                'job_name': job_name,
                'project_name': project_name,
                'domain': layer_data['domain'],
                'input_tables': layer_data['input_tables'],
                'output_table': layer_data['output_table'],
                'actual_columns_used': layer_data['actual_columns_used'],
                'created_files': {k: str(v) for k, v in created_files.items()},
                'conversion_timestamp': datetime.now().isoformat()
            }
            
            with open(metadata_file, 'w') as f:
                json.dump(conversion_metadata, f, indent=2)
            logger.info(f"Saved conversion metadata to {metadata_file}")
            
            logger.info("🎉 Conversion completed successfully!")
            
            # Log all created files
            logger.info("Created SQL files:")
            for file_type, file_path in created_files.items():
                logger.info(f"  {file_type}: {file_path}")
            
            logger.info(f"📝 Note: Use 'dbt_yaml_generator.py' to create YAML files with database introspection")
            
            return True
                
        except Exception as e:
            logger.error(f"Conversion failed: {e}")
            return False
        finally:
            await self.matillion_client.close()

async def main():
    """Main entry point."""
    parser = argparse.ArgumentParser(description="Convert Matillion jobs to DBT models")
    parser.add_argument("--job-name", help="Name of the Matillion job to convert")
    parser.add_argument("--project-name", help="Name of the Matillion project")
    parser.add_argument("--list-projects", action="store_true", help="List available projects")
    parser.add_argument("--list-jobs", help="List jobs in specified project")
    
    args = parser.parse_args()
    
    # Load configuration
    config = ConverterConfig.from_env()
    
    # Create converter
    converter = MatillionToDBTConverter(config)
    
    try:
        if args.list_projects:
            # List available projects
            projects = await converter.matillion_client.get_projects()
            print("Available projects:")
            for project in projects:
                print(f"  - {project}")
            return
        
        if args.list_jobs:
            # List jobs in project
            jobs = await converter.matillion_client.get_jobs(args.list_jobs)
            print(f"Jobs in project '{args.list_jobs}':")
            for job in jobs:
                print(f"  - {job.get('name', 'Unknown')}")
            return
        
        # Validate required arguments for conversion
        if not args.project_name or not args.job_name:
            parser.error("--project-name and --job-name are required for conversion")
        
        # Run conversion
        success = await converter.convert_job(args.project_name, args.job_name)
        sys.exit(0 if success else 1)
        
    except KeyboardInterrupt:
        logger.info("Conversion interrupted by user")
        sys.exit(1)
    except Exception as e:
        logger.error(f"Unexpected error: {e}")
        sys.exit(1)
    finally:
        await converter.matillion_client.close()

if __name__ == "__main__":
    asyncio.run(main())