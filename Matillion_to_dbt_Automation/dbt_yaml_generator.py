#!/usr/bin/env python3
"""
DBT YAML Generator with Database Introspection
==============================================

This script handles the generation of DBT YAML files by connecting to Redshift
and analyzing table schemas to create intelligent descriptions with examples.

Features:
- Connects to Redshift to analyze actual table schemas
- Generates intelligent column descriptions with database examples
- Creates sources.yml, staging model YAML, and intermediate model YAML files
- Supports force regeneration with --regenerate-sources flag

Usage:
    python dbt_yaml_generator.py --domain "customer_service" --tables "src_custsvc_users,src_custsvc_user_metadata"
    python dbt_yaml_generator.py --regenerate-sources --domain "customer_service"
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
from datetime import datetime
from dotenv import load_dotenv

# Load environment variables from .env file
load_dotenv()

try:
    import psycopg2
except ImportError:
    print("Warning: psycopg2 not available. Redshift schema introspection will be disabled.")
    psycopg2 = None

# Setup logging using environment variables
log_level = os.getenv("LOG_LEVEL", "INFO").upper()
log_file = os.getenv("LOG_FILE", "yaml_generator.log")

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
class YAMLGeneratorConfig:
    """Configuration for the DBT YAML generator."""
    dbt_project_root: str
    redshift_params: Dict[str, str] = None
    regenerate_sources: bool = False  # Force regeneration of sources.yml with intelligent descriptions
    
    @classmethod
    def from_env(cls):
        """Create configuration from environment variables loaded from .env file."""
        
        # Build Redshift parameters from environment variables
        redshift_params = None
        if all(os.getenv(var) for var in ["REDSHIFT_HOST", "REDSHIFT_USER", "REDSHIFT_PASSWORD"]):
            redshift_params = {
                'host': os.getenv("REDSHIFT_HOST"),
                'port': int(os.getenv("REDSHIFT_PORT", "5439")),
                'database': os.getenv("REDSHIFT_DATABASE"),
                'user': os.getenv("REDSHIFT_USER"),
                'password': os.getenv("REDSHIFT_PASSWORD"),
                'schema': os.getenv("REDSHIFT_SCHEMA", "analytics")
            }
        
        return cls(
            dbt_project_root=os.getenv("DBT_PROJECT_ROOT", "./dbt"),
            redshift_params=redshift_params
        )

class RedshiftSchemaAnalyzer:
    """Analyzes Redshift table schemas to generate intelligent descriptions."""
    
    def __init__(self, connection_params: Dict[str, str]):
        self.connection_params = connection_params
        
        # PERFORMANCE OPTIMIZATION: Cache for schema analysis results
        self._schema_cache = {}
        
        # Predefined column descriptions for standard columns
        self.predefined_descriptions = {
            'customer_code': 'The unique customer identification code',
            'id': 'The unique identifier for this record',
            'provider_id': 'The unique identifier for the healthcare provider',
            'event_name': 'The name of the event being tracked',
            'user_id': 'The unique identifier for the user',
            'event_time': 'The timestamp when the event occurred',
            'tracking_token': 'The unique token used for tracking user sessions',
            'kloggyr_pk': 'The primary key for Kloggyr logging system',
            'name': 'The display name of the entity',
            'product_name': 'The name of the product or service',
            'event_data': 'JSON or structured data containing event details',
            'message': 'The log message or event description',
            'filename': 'The name of the file being processed',
            'host': 'The hostname or server where the event originated',
            'deployment': 'The deployment environment (prod, dev, staging)',
            'hungarian_typed': 'Hungarian notation type indicator',
            'level': 'The log level or severity of the event',
            'referrer': 'The URL or source that referred to this page/action',
            'npi': 'National Provider Identifier for healthcare providers',
            'utm_param': 'UTM tracking parameters for marketing attribution',
            'new': 'Indicates whether this is a new record or entity',
            'last_name': 'The last name or surname of the person',
            'first_name': 'The first name or given name of the person',
            'loaded_at': 'The timestamp when this record was loaded into the system'
        }
    
    async def get_table_schema_info_with_samples(self, schema: str, table: str, sample_size: int = 100) -> Dict[str, any]:
        """Get detailed table schema information from Redshift with intelligent sample analysis."""
        if psycopg2 is None:
            logger.warning("psycopg2 not available, cannot get schema info")
            return {}
        
        # PERFORMANCE OPTIMIZATION: Check cache first
        cache_key = f"{schema}.{table}:{sample_size}"
        if cache_key in self._schema_cache:
            logger.info(f"⚡ Using cached schema info for {cache_key}")
            return self._schema_cache[cache_key]
        
        try:
            # Remove 'schema' from connection params as it's not a valid psycopg2 parameter
            conn_params = {k: v for k, v in self.connection_params.items() if k != 'schema'}
            conn = psycopg2.connect(**conn_params)
            cursor = conn.cursor()
            
            # Set the search path to the desired schema
            cursor.execute(f"SET search_path TO {schema}")
            cursor.execute("COMMIT")
            
            logger.info(f"Analyzing table {schema}.{table} with {sample_size} sample rows...")
            
            # Get column information with detailed metadata
            columns_sql = f"""
            SELECT
                column_name,
                data_type,
                is_nullable,
                column_default,
                character_maximum_length,
                numeric_precision,
                numeric_scale
            FROM information_schema.columns
            WHERE table_schema = '{schema}'
            AND table_name = '{table}'
            ORDER BY ordinal_position
            """
            
            cursor.execute(columns_sql)
            columns_raw = cursor.fetchall()
            
            # Format column information
            columns = []
            for col in columns_raw:
                column_info = {
                    'column_name': col[0],
                    'data_type': col[1],
                    'is_nullable': col[2],
                    'column_default': col[3],
                    'character_maximum_length': col[4],
                    'numeric_precision': col[5],
                    'numeric_scale': col[6]
                }
                columns.append(column_info)
            
            # Get sample data for intelligent analysis
            sample_sql = f"SELECT * FROM {schema}.{table} LIMIT {sample_size}"
            cursor.execute(sample_sql)
            sample_data = cursor.fetchall()
            
            # Get column names for sample data
            column_names = [desc[0] for desc in cursor.description]
            formatted_samples = []
            for row in sample_data:
                formatted_samples.append(dict(zip(column_names, row)))
            
            # Analyze data patterns for each column
            column_analysis = await self._analyze_column_patterns(column_names, formatted_samples)
            
            # Get row count and additional table stats
            count_sql = f"SELECT COUNT(*) FROM {schema}.{table}"
            cursor.execute(count_sql)
            row_count = cursor.fetchone()[0]
            
            # Get table creation info if available (Redshift doesn't support table_comment in information_schema)
            table_info_sql = f"""
            SELECT 
                table_type
            FROM information_schema.tables 
            WHERE table_schema = '{schema}' 
            AND table_name = '{table}'
            """
            cursor.execute(table_info_sql)
            table_info = cursor.fetchone()
            
            cursor.close()
            conn.close()
            
            # PERFORMANCE OPTIMIZATION: Cache the result before returning
            result = {
                'schema': schema,
                'table': table,
                'columns': columns,
                'sample_data': formatted_samples[:10],  # Store only first 10 for reference
                'column_analysis': column_analysis,
                'row_count': row_count,
                'table_type': table_info[0] if table_info else 'BASE TABLE',
                'table_comment': None,  # Redshift doesn't support table comments in information_schema
                'sample_size_analyzed': len(formatted_samples)
            }
            
            self._schema_cache[cache_key] = result
            logger.info(f"📝 Cached schema info for {cache_key}")
            return result
            
        except Exception as e:
            logger.warning(f"Could not get schema info for {schema}.{table}: {e}")
            return {}
    
    async def _analyze_column_patterns(self, column_names: List[str], sample_data: List[Dict]) -> Dict[str, Dict]:
        """Analyze patterns in sample data to generate intelligent column descriptions."""
        
        analysis = {}
        
        for col_name in column_names:
            col_name_lower = col_name.lower()
            
            # Extract all values for this column
            values = []
            for row in sample_data:
                if col_name in row and row[col_name] is not None:
                    values.append(str(row[col_name]).strip())
            
            if not values:
                analysis[col_name] = {
                    'pattern_type': 'empty',
                    'description': f'The {col_name_lower.replace("_", " ")} field (no data available)',
                    'sample_values': [],
                    'unique_count': 0,
                    'null_count': len(sample_data)
                }
                continue
            
            # Basic stats
            unique_values = list(set(values))
            null_count = len(sample_data) - len(values)
            
            # Pattern analysis
            pattern_analysis = self._identify_data_patterns(col_name, values, unique_values)
            
            analysis[col_name] = {
                'pattern_type': pattern_analysis['type'],
                'description': pattern_analysis['description'],
                'sample_values': unique_values[:5],  # First 5 unique values
                'unique_count': len(unique_values),
                'null_count': null_count,
                'data_patterns': pattern_analysis.get('patterns', [])
            }
        
        return analysis
    
    def _identify_data_patterns(self, col_name: str, values: List[str], unique_values: List[str]) -> Dict[str, str]:
        """Identify data patterns and generate intelligent descriptions."""
        
        col_lower = col_name.lower()
        
        # Analyze value patterns
        patterns = []
        
        # Check for ID patterns
        if col_lower.endswith('_id') or col_lower == 'id':
            if all(val.isdigit() for val in values if val):
                patterns.append('numeric_id')
                return {
                    'type': 'identifier',
                    'description': f'Unique numeric identifier for {col_lower.replace("_id", "").replace("_", " ")}',
                    'patterns': patterns
                }
            elif all(len(val) > 10 for val in values if val):
                patterns.append('guid_id')
                return {
                    'type': 'identifier', 
                    'description': f'Unique string identifier for {col_lower.replace("_id", "").replace("_", " ")}',
                    'patterns': patterns
                }
        
        # Check for email patterns
        if 'email' in col_lower:
            if any('@' in val for val in values if val):
                patterns.append('email_format')
                return {
                    'type': 'contact',
                    'description': 'Email address for communication',
                    'patterns': patterns
                }
        
        # Check for name patterns
        if any(name_word in col_lower for name_word in ['first_name', 'last_name', 'name']):
            if all(val.replace(' ', '').replace('-', '').replace("'", '').isalpha() for val in values if val and len(val) > 0):
                patterns.append('person_name')
                return {
                    'type': 'personal_info',
                    'description': f'The {col_lower.replace("_", " ")} of the person',
                    'patterns': patterns
                }
        
        # Check for boolean/flag patterns
        boolean_values = {'true', 'false', '1', '0', 'yes', 'no', 't', 'f', 'y', 'n'}
        if all(val.lower() in boolean_values for val in unique_values if val):
            patterns.append('boolean_flag')
            return {
                'type': 'flag',
                'description': f'Boolean flag indicating {col_lower.replace("_", " ")} status',
                'patterns': patterns
            }
        
        # Check for timestamp patterns
        if any(time_word in col_lower for time_word in ['created_at', 'updated_at', 'timestamp', '_at', 'time']):
            patterns.append('timestamp')
            return {
                'type': 'temporal',
                'description': f'Timestamp indicating when the {col_lower.replace("_at", "").replace("_", " ")} occurred',
                'patterns': patterns
            }
        
        # Check for code patterns
        if any(code_word in col_lower for code_word in ['code', 'type', 'status']):
            if len(unique_values) < len(values) * 0.1:  # Low cardinality suggests categories
                patterns.append('categorical_code')
                sample_vals = ', '.join(unique_values[:3])
                return {
                    'type': 'categorical',
                    'description': f'Code or category for {col_lower.replace("_", " ")} (e.g., {sample_vals})',
                    'patterns': patterns
                }
        
        # Check for URL patterns
        if any('http' in val.lower() or 'www' in val.lower() for val in values if val):
            patterns.append('url')
            return {
                'type': 'reference',
                'description': f'URL or web reference for {col_lower.replace("_", " ")}',
                'patterns': patterns
            }
        
        # Check for numeric patterns
        try:
            numeric_values = [float(val) for val in values if val and val.replace('.', '').replace('-', '').isdigit()]
            if len(numeric_values) > len(values) * 0.8:  # Mostly numeric
                if all(val >= 0 and val <= 100 for val in numeric_values):
                    patterns.append('percentage')
                    return {
                        'type': 'metric',
                        'description': f'Percentage or rate value for {col_lower.replace("_", " ")}',
                        'patterns': patterns
                    }
                elif all(val >= 0 for val in numeric_values):
                    patterns.append('count_metric')
                    return {
                        'type': 'metric',
                        'description': f'Count or quantity value for {col_lower.replace("_", " ")}',
                        'patterns': patterns
                    }
        except:
            pass
        
        # Default fallback with sample values
        if unique_values:
            sample_vals = ', '.join(unique_values[:3])
            patterns.append('text_data')
            return {
                'type': 'general',
                'description': f'Text field containing {col_lower.replace("_", " ")} information (e.g., {sample_vals})',
                'patterns': patterns
            }
        else:
            return {
                'type': 'unknown',
                'description': f'The {col_lower.replace("_", " ")} field',
                'patterns': ['unknown']
            }
    
    def _is_safe_for_examples(self, column_name: str, sample_values: list) -> bool:
        """Check if a column is safe to show examples for (non-sensitive data)."""
        
        # Convert column name to lowercase for matching
        col_lower = column_name.lower()
        
        # Define sensitive column patterns - do not show examples for these
        sensitive_patterns = [
            # Personal identifiers
            'email', 'phone', 'ssn', 'social_security', 'tax_id', 'ein',
            # Names and addresses  
            'first_name', 'last_name', 'full_name', 'address', 'street', 'zip', 'postal',
            # Financial and medical
            'salary', 'income', 'credit', 'account', 'card', 'medical', 'diagnosis',
            # Authentication and security
            'password', 'token', 'key', 'secret', 'hash', 'salt',
            # User-generated content that might be sensitive
            'comment', 'note', 'description', 'feedback', 'review'
        ]
        
        # Check if column name contains any sensitive patterns
        for pattern in sensitive_patterns:
            if pattern in col_lower:
                return False
        
        # Define safe column patterns - these are typically fine to show examples
        safe_patterns = [
            # System fields
            'id', 'status', 'type', 'category', 'priority', 'level',
            # Timestamps and dates (non-personal)
            'created_at', 'updated_at', 'timestamp', 'date', 'time',
            # Business categorization
            'department', 'division', 'region', 'country', 'state', 'city',
            # Product/service related
            'product', 'service', 'plan', 'version', 'code', 'sku',
            # Flags and indicators
            'active', 'enabled', 'deleted', 'processed', 'completed'
        ]
        
        # If column matches safe patterns, it's generally OK
        for pattern in safe_patterns:
            if pattern in col_lower:
                return True
        
        # For other columns, check the actual sample values for obvious PII
        if sample_values:
            for val in sample_values[:3]:  # Check first few values
                val_str = str(val).lower() if val else ''
                
                # Check for email-like patterns
                if '@' in val_str and '.' in val_str:
                    return False
                    
                # Check for phone number patterns (contains only digits, spaces, dashes, parentheses)
                import re
                if re.match(r'^[\d\s\-\(\)]+$', val_str) and len(val_str.replace(' ', '').replace('-', '').replace('(', '').replace(')', '')) >= 10:
                    return False
        
        # Default to safe for generic columns (like counts, flags, etc.)
        return True

    def _clean_existing_examples(self, description: str, column_name: str) -> str:
        """Remove existing examples from description if column is sensitive."""
        if not self._is_safe_for_examples(column_name, []):
            # Remove any existing examples from the description
            import re
            # Remove patterns like ". Examples: 'xxx', 'yyy', 'zzz'"
            clean_desc = re.sub(r'\.\s*Examples:\s*[\'"][^\'\"]*[\'"][^\.\n]*', '', description)
            # Remove patterns like "(e.g., xxx, yyy, zzz)"
            clean_desc = re.sub(r'\s*\(e\.g\.,\s*[^\)]+\)', '', clean_desc)
            return clean_desc.strip()
        return description

    def generate_column_description_from_analysis(self, column_name: str, column_analysis: Dict, column_info: Dict = None) -> str:
        """Generate intelligent column description based on data pattern analysis with sample values."""
        
        # Use analysis if available, otherwise fallback to traditional method
        if column_analysis and column_analysis.get('description'):
            base_description = column_analysis['description']
            
            # Clean any existing examples from sensitive columns
            base_description = self._clean_existing_examples(base_description, column_name)
            
            # Enhance with additional context
            sample_values = column_analysis.get('sample_values', [])
            unique_count = column_analysis.get('unique_count', 0)
            null_count = column_analysis.get('null_count', 0)
            
            # Only add sample values if the column is safe for examples
            if sample_values and self._is_safe_for_examples(column_name, sample_values):
                # Clean and format sample values
                clean_samples = []
                for val in sample_values[:5]:  # Limit to 5 examples
                    if val is not None and str(val).strip():
                        # Truncate very long values
                        val_str = str(val).strip()
                        if len(val_str) > 50:
                            val_str = val_str[:47] + "..."
                        clean_samples.append(val_str)
                
                if clean_samples:
                    examples_str = "', '".join(clean_samples)
                    base_description += f". Examples: '{examples_str}'"
                    print(f"✅ Added examples for safe column '{column_name}': {examples_str[:50]}...")
            elif sample_values:
                print(f"🔒 Skipped examples for sensitive column '{column_name}' (privacy protection)")
            
            # Add cardinality information for categorical fields
            if column_analysis.get('pattern_type') == 'categorical' and unique_count > 0:
                if unique_count <= 15 and not sample_values:  # Only if we don't already have examples
                    values_str = ', '.join(sample_values)
                    base_description += f". Possible values: {values_str}"
                elif unique_count > 15:
                    base_description += f". Has {unique_count} distinct values"
            
            # Add null information if significant
            total_analyzed = unique_count + null_count
            if null_count > 0 and total_analyzed > 0:
                null_percentage = (null_count / total_analyzed) * 100
                if null_percentage > 10:  # Only mention if >10% nulls
                    base_description += f" (nullable field)"
            
            return base_description
        
        # Fallback to traditional method
        return self.generate_column_description_traditional(column_name, column_info or {}, [])
    
    def generate_column_description_traditional(self, column_name: str, column_info: Dict, sample_values: List) -> str:
        """Traditional column description generation method (fallback)."""
        col_name = column_name.lower()
        data_type = column_info.get('data_type', '').lower()
        
        # Check for predefined descriptions first
        if col_name in self.predefined_descriptions:
            base_description = self.predefined_descriptions[col_name]
            # Clean any existing examples from sensitive columns
            return self._clean_existing_examples(base_description, column_name)
        
        # Common patterns
        if col_name.endswith('_id'):
            entity = col_name[:-3].replace('_', ' ')
            return f"The unique identifier for the {entity}"
        
        elif col_name == 'id':
            return "The unique identifier for this record"
        
        elif 'created_at' in col_name or 'timestamp' in col_name:
            return f"The timestamp when the {col_name.replace('_at', '').replace('_', ' ')} occurred"
        
        elif 'name' in col_name:
            return f"The name or title of the {col_name.replace('_name', '').replace('_', ' ')}"
        
        elif 'code' in col_name:
            return f"The code identifier for the {col_name.replace('_code', '').replace('_', ' ')}"
        
        elif 'email' in col_name:
            return "The email address"
        
        elif 'active' in col_name or col_name.startswith('is_'):
            return f"Indicates whether the {col_name.replace('is_', '').replace('_active', '').replace('_', ' ')} is active/enabled"
        
        elif 'description' in col_name:
            return f"A detailed description of the {col_name.replace('_description', '').replace('_', ' ')}"
        
        elif 'type' in col_name:
            return f"The type or category of the {col_name.replace('_type', '').replace('_', ' ')}"
        
        # Data type specific
        elif 'boolean' in data_type:
            return f"A boolean flag indicating {col_name.replace('_', ' ')}"
        
        elif 'timestamp' in data_type or 'date' in data_type:
            return f"The date and time for {col_name.replace('_', ' ')}"
        
        elif 'integer' in data_type or 'bigint' in data_type:
            return f"A numeric value for {col_name.replace('_', ' ')}"
        
        else:
            # Generic description
            return f"The {col_name.replace('_', ' ')} field"

class DBTYAMLGenerator:
    """Generates DBT YAML files with intelligent descriptions from database introspection."""
    
    def __init__(self, config: YAMLGeneratorConfig):
        self.config = config
        self.dbt_root = Path(config.dbt_project_root)
        self.models_dir = self.dbt_root / "models"
        self.schema_analyzer = RedshiftSchemaAnalyzer(config.redshift_params) if config.redshift_params else None
        
    async def generate_sources_yaml(self, domain: str, table_names: List[str]) -> Path:
        """Generate sources.yml file with intelligent descriptions."""
        
        if not self.schema_analyzer:
            logger.error("No Redshift connection configured. Cannot generate intelligent descriptions.")
            return None
        
        # Create staging directory
        staging_dir = self.models_dir / f"staging/{domain}"
        staging_dir.mkdir(parents=True, exist_ok=True)
        
        sources_file = staging_dir / f"_{domain}__sources.yml"
        
        logger.info(f"Generating sources YAML for domain '{domain}' with {len(table_names)} tables...")
        
        # Check if file exists and merge if needed
        existing_sources = await self._read_existing_yaml(sources_file)
        existing_tables = []
        if existing_sources and 'sources' in existing_sources and existing_sources['sources']:
            existing_tables = existing_sources['sources'][0].get('tables', [])
            logger.info(f"📋 Found existing sources file with {len(existing_tables)} tables")
        
        # Get existing table names to avoid duplicates
        existing_table_names = {table['name'] for table in existing_tables}
        
        # Generate intelligent table descriptions for new tables only
        new_tables = []
        for table_name in table_names:
            if table_name in existing_table_names:
                logger.info(f"⏩ Skipping existing table: {table_name}")
                continue
                
            logger.info(f"📊 Analyzing new table: {table_name}")
            
            # Get schema information with samples
            schema_info = await self.schema_analyzer.get_table_schema_info_with_samples('analytics', table_name)
            
            if schema_info and 'columns' in schema_info:
                columns = []
                column_analysis = schema_info.get('column_analysis', {})
                
                for col_info in schema_info['columns']:
                    col_name = col_info['column_name']
                    
                    # Use intelligent analysis if available
                    if col_name in column_analysis:
                        description = self.schema_analyzer.generate_column_description_from_analysis(
                            col_name, column_analysis[col_name], col_info
                        )
                    else:
                        description = self.schema_analyzer.generate_column_description_traditional(
                            col_name, col_info, []
                        )
                    
                    columns.append({
                        'name': col_name,
                        'description': description,
                        'data_type': col_info.get('data_type', 'varchar')
                    })
                
                logger.info(f"✅ Generated {len(columns)} intelligent column descriptions for {table_name}")
            else:
                logger.warning(f"Could not get schema info for {table_name}, using basic description")
                columns = []
            
            new_tables.append({
                'name': table_name,
                'description': f'Raw {table_name} data from source system',
                'columns': columns
            })
        
        # Merge existing and new tables
        all_tables = existing_tables + new_tables
        
        if new_tables:
            logger.info(f"➕ Added {len(new_tables)} new tables to existing {len(existing_tables)} tables")
        else:
            logger.info(f"ℹ️ All {len(table_names)} tables already exist in sources file")
        
        # Create sources configuration
        sources_config = {
            'version': 2,
            'sources': [{
                'name': domain,
                'description': f'Raw data for {domain} domain',
                'schema': 'analytics',
                'tables': all_tables
            }]
        }
        
        # Write YAML file
        await self._write_yaml_file(sources_file, sources_config)
        
        logger.info(f"📄 Updated sources YAML: {sources_file} (total: {len(all_tables)} tables)")
        return sources_file
    
    async def generate_model_yaml(self, domain: str, model_names: List[str], layer: str) -> Path:
        """Generate model YAML file with intelligent descriptions."""
        
        # Create model directory
        model_dir = self.models_dir / f"{layer}/{domain}"
        model_dir.mkdir(parents=True, exist_ok=True)
        
        if layer == 'staging':
            yaml_file = model_dir / f"_{domain}__stg_models.yml"
        else:
            yaml_file = model_dir / f"_{domain}_models.yml"
        
        logger.info(f"Generating {layer} model YAML for domain '{domain}' with {len(model_names)} models...")
        
        # Check if file exists and merge if needed
        existing_yaml = await self._read_existing_yaml(yaml_file)
        existing_models = []
        if existing_yaml and 'models' in existing_yaml:
            existing_models = existing_yaml.get('models', [])
            logger.info(f"📋 Found existing {layer} models file with {len(existing_models)} models")
        
        # Get existing model names to avoid duplicates
        existing_model_names = {model['name'] for model in existing_models}
        
        # Generate descriptions for new models only
        new_models = []
        for model_name in model_names:
            if model_name in existing_model_names:
                logger.info(f"⏩ Skipping existing {layer} model: {model_name}")
                continue
                
            # For staging models, try to get source table info
            if layer == 'staging' and model_name.startswith('stg_'):
                # Extract source table name from staging model name
                source_table = model_name.replace(f'stg_{domain}__', '')
                
                logger.info(f"📊 Analyzing source table for new staging model: {source_table}")
                
                if self.schema_analyzer:
                    schema_info = await self.schema_analyzer.get_table_schema_info_with_samples('analytics', source_table)
                    
                    if schema_info and 'columns' in schema_info:
                        columns = []
                        column_analysis = schema_info.get('column_analysis', {})
                        
                        for col_info in schema_info['columns']:
                            col_name = col_info['column_name']
                            
                            if col_name in column_analysis:
                                description = self.schema_analyzer.generate_column_description_from_analysis(
                                    col_name, column_analysis[col_name], col_info
                                )
                            else:
                                description = self.schema_analyzer.generate_column_description_traditional(
                                    col_name, col_info, []
                                )
                            
                            columns.append({
                                'name': col_name,
                                'description': description,
                                'data_type': col_info.get('data_type', 'varchar')
                            })
                        
                        new_models.append({
                            'name': model_name,
                            'description': f"Staging model for {source_table} - standardized column names and data types",
                            'columns': columns
                        })
                        
                        logger.info(f"✅ Generated staging model YAML for {model_name}")
                        continue
            
            # For intermediate models, parse SQL file to extract columns from final CTE
            elif layer == 'intermediate' and model_name.startswith('int_'):
                logger.info(f"📊 Parsing SQL file for new intermediate model: {model_name}")
                
                # Try to find and parse the SQL file
                sql_file_path = model_dir / f"{model_name}.sql"
                if sql_file_path.exists():
                    try:
                        columns = await self._parse_intermediate_model_columns(sql_file_path, domain)
                        if columns:
                            new_models.append({
                                'name': model_name,
                                'description': f"Intermediate model combining and transforming data from multiple staging models",
                                'columns': columns
                            })
                            logger.info(f"✅ Generated intermediate model YAML with {len(columns)} columns for {model_name}")
                            continue
                    except Exception as e:
                        logger.warning(f"Could not parse SQL file for {model_name}: {e}")
                        # Fall through to basic structure
                else:
                    logger.warning(f"SQL file not found for intermediate model: {sql_file_path}")
                    # Fall through to basic structure
            
            # For other models or if no schema info available, create basic structure
            new_models.append({
                'name': model_name,
                'description': f"DBT {layer} model: {model_name}",
                'columns': [
                    {'name': 'id', 'description': 'Primary identifier'},
                    {'name': 'loaded_at', 'description': 'Timestamp when record was loaded'}
                ]
            })
        
        # Merge existing and new models
        all_models = existing_models + new_models
        
        if new_models:
            logger.info(f"➕ Added {len(new_models)} new {layer} models to existing {len(existing_models)} models")
        else:
            logger.info(f"ℹ️ All {len(model_names)} {layer} models already exist in YAML file")
        
        # Create models configuration
        models_config = {
            'version': 2,
            'models': all_models
        }
        
        # Write YAML file
        await self._write_yaml_file(yaml_file, models_config)
        
        logger.info(f"📄 Updated {layer} model YAML: {yaml_file} (total: {len(all_models)} models)")
        return yaml_file
    
    async def regenerate_existing_sources(self, domain: str) -> Path:
        """Regenerate existing sources.yml with intelligent descriptions."""
        
        staging_dir = self.models_dir / f"staging/{domain}"
        sources_file = staging_dir / f"_{domain}__sources.yml"
        
        if not sources_file.exists():
            logger.error(f"Sources file not found: {sources_file}")
            return None
        
        logger.info(f"🔄 Regenerating sources file with intelligent descriptions: {sources_file}")
        
        # Read existing sources file
        try:
            import yaml
            with open(sources_file, 'r') as f:
                existing_sources = yaml.safe_load(f)
        except Exception as e:
            logger.error(f"Could not read existing sources file: {e}")
            return None
        
        if not existing_sources or 'sources' not in existing_sources:
            logger.error("No sources found in existing file")
            return None
        
        # Get table names from existing file
        source = existing_sources['sources'][0]
        existing_tables = source.get('tables', [])
        table_names = [table['name'] for table in existing_tables]
        
        logger.info(f"Found {len(table_names)} tables to regenerate: {table_names}")
        
        # Regenerate with intelligent descriptions
        return await self.generate_sources_yaml(domain, table_names)
    
    async def _parse_intermediate_model_columns(self, sql_file_path: Path, domain: str) -> List[Dict]:
        """Parse intermediate model SQL file to extract columns from final CTE."""
        try:
            with open(sql_file_path, 'r') as f:
                sql_content = f.read()
            
            # Extract columns from the final CTE
            final_columns = self._extract_final_cte_columns(sql_content)
            
            if not final_columns:
                logger.warning("Could not extract columns from final CTE")
                return []
            
            logger.info(f"📝 Extracted {len(final_columns)} columns from final CTE: {final_columns}")
            
            # Generate descriptions for each column using source table analysis
            columns = []
            for col_name in final_columns:
                # Try to find the source table for this column by analyzing staging model references
                source_description = await self._get_column_description_from_staging_models(col_name, domain)
                
                columns.append({
                    'name': col_name,
                    'description': source_description or self.schema_analyzer.generate_column_description_traditional(col_name, {}, []) if self.schema_analyzer else f"The {col_name.replace('_', ' ')} field"
                })
            
            return columns
            
        except Exception as e:
            logger.error(f"Error parsing SQL file {sql_file_path}: {e}")
            return []
    
    def _extract_final_cte_columns(self, sql_content: str) -> List[str]:
        """Extract column names from the final CTE SELECT statement."""
        import re
        
        # Find the final CTE pattern - more flexible to handle different table names
        final_cte_pattern = r'final\s+as\s*\(\s*select\s+(.*?)\s+from\s+\w+\s*\)'
        match = re.search(final_cte_pattern, sql_content, re.DOTALL | re.IGNORECASE)
        
        if not match:
            logger.warning("Could not find final CTE in SQL content")
            return []
        
        select_columns = match.group(1)
        
        # Split by comma and clean up column names
        columns = []
        for col in select_columns.split(','):
            col = col.strip()
            # Remove any aliases or AS clauses, just get the final column name
            if ' as ' in col.lower():
                col = col.split(' as ')[-1].strip()
            # Remove any table prefixes
            if '.' in col and not col.startswith('current_timestamp'):
                col = col.split('.')[-1]
            # Clean up whitespace and quotes
            col = col.strip().replace('"', '').replace("'", '')
            if col and col not in ['', 'select', 'from', 'where']:
                columns.append(col)
        
        return columns
    
    async def _get_column_description_from_staging_models(self, col_name: str, domain: str) -> str:
        """Try to get column description by looking up source table analysis for staging models."""
        if not self.schema_analyzer:
            return None
        
        # List of common source tables for customer service domain
        common_tables = [
            'src_custsvc_users',
            'src_custsvc_user_metadata', 
            'src_custsvc_deployment_setting_options',
            'src_custsvc_group_options',
            'src_custsvc_user_legacy_mapping'
        ]
        
        # Try to find the column in any of the source tables
        for table in common_tables:
            try:
                schema_info = await self.schema_analyzer.get_table_schema_info_with_samples('analytics', table)
                if schema_info and 'columns' in schema_info:
                    column_analysis = schema_info.get('column_analysis', {})
                    
                    # Check if this column exists in this table
                    for col_info in schema_info['columns']:
                        if col_info['column_name'].lower() == col_name.lower():
                            if col_name in column_analysis:
                                return self.schema_analyzer.generate_column_description_from_analysis(
                                    col_name, column_analysis[col_name], col_info
                                )
                            else:
                                return self.schema_analyzer.generate_column_description_traditional(
                                    col_name, col_info, []
                                )
            except Exception as e:
                logger.debug(f"Could not analyze table {table} for column {col_name}: {e}")
                continue
        
        return None
    
    async def _read_existing_yaml(self, yaml_file_path: Path) -> Dict:
        """Read existing YAML file and return its content, or empty dict if not found."""
        if not yaml_file_path.exists():
            return {}
        
        try:
            import yaml
            with open(yaml_file_path, 'r') as f:
                return yaml.safe_load(f) or {}
        except Exception as e:
            logger.warning(f"Could not read existing YAML file {yaml_file_path}: {e}")
            return {}
    
    async def _write_yaml_file(self, file_path: Path, config: Dict):
        """Write YAML configuration to file with proper formatting."""
        
        try:
            import yaml
            
            # Custom YAML dumper for consistent indentation
            class CustomYamlDumper(yaml.SafeDumper):
                def increase_indent(self, flow=False, indentless=False):
                    return super(CustomYamlDumper, self).increase_indent(flow, False)
            
            # Write YAML with proper structure and spacing
            yaml_content = yaml.dump(
                config, 
                Dumper=CustomYamlDumper,
                default_flow_style=False, 
                sort_keys=False, 
                indent=2, 
                width=120, 
                allow_unicode=True
            )
            
            # Add proper spacing between tables/models
            lines = yaml_content.split('\n')
            formatted_lines = []
            
            for i, line in enumerate(lines):
                # Add blank line before new table/model (except the first one)
                if line.strip().startswith('- name:') and i > 0:
                    # Look back to see if previous non-empty line was also a table/model
                    prev_lines = [l for l in lines[:i] if l.strip()]
                    if prev_lines and not prev_lines[-1].strip().startswith(('tables:', 'models:')):
                        formatted_lines.append('')
                
                formatted_lines.append(line)
            
            with open(file_path, 'w') as f:
                f.write('\n'.join(formatted_lines))
                
        except ImportError:
            logger.error("PyYAML not installed. Cannot create YAML files.")
            return None

async def main():
    """Main entry point."""
    parser = argparse.ArgumentParser(description="Generate DBT YAML files with database introspection")
    parser.add_argument("--domain", required=True, help="Domain/service area (e.g., customer_service)")
    parser.add_argument("--tables", help="Comma-separated list of table names for sources.yml generation")
    parser.add_argument("--models", help="Comma-separated list of model names for model YAML generation")
    parser.add_argument("--layer", default="staging", help="Model layer (staging, intermediate, marts)")
    parser.add_argument("--regenerate-sources", action="store_true", help="Regenerate existing sources.yml with intelligent descriptions")
    
    args = parser.parse_args()
    
    # Load configuration
    config = YAMLGeneratorConfig.from_env()
    config.regenerate_sources = args.regenerate_sources
    
    if not config.redshift_params:
        logger.error("No Redshift connection configured. Please set REDSHIFT_* environment variables.")
        sys.exit(1)
    
    # Create YAML generator
    generator = DBTYAMLGenerator(config)
    
    try:
        if args.regenerate_sources:
            # Regenerate existing sources
            sources_file = await generator.regenerate_existing_sources(args.domain)
            if sources_file:
                logger.info(f"✅ Successfully regenerated sources: {sources_file}")
            else:
                logger.error("❌ Failed to regenerate sources")
                sys.exit(1)
        
        elif args.tables:
            # Generate new sources.yml
            table_names = [name.strip() for name in args.tables.split(',')]
            sources_file = await generator.generate_sources_yaml(args.domain, table_names)
            if sources_file:
                logger.info(f"✅ Successfully generated sources: {sources_file}")
            else:
                logger.error("❌ Failed to generate sources")
                sys.exit(1)
        
        elif args.models:
            # Generate model YAML
            model_names = [name.strip() for name in args.models.split(',')]
            model_file = await generator.generate_model_yaml(args.domain, model_names, args.layer)
            if model_file:
                logger.info(f"✅ Successfully generated {args.layer} model YAML: {model_file}")
            else:
                logger.error("❌ Failed to generate model YAML")
                sys.exit(1)
        
        else:
            parser.error("Must specify either --tables, --models, or --regenerate-sources")
        
    except KeyboardInterrupt:
        logger.info("YAML generation interrupted by user")
        sys.exit(1)
    except Exception as e:
        logger.error(f"Unexpected error: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)

if __name__ == "__main__":
    asyncio.run(main())