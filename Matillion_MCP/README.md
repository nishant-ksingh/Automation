# Matillion MCP Integration for Claude Code

This directory contains the Model Context Protocol (MCP) integration for Matillion ETL, allowing Claude Code to interact with your Matillion instance.

## Files Overview

- `matillion_mcp_server.py` - Main MCP server implementation
- `mcp_matillion_client.py` - MCP client for testing and direct usage
- `test_matillion_connection.py` - Basic connection testing script
- `integrations.py` - AWS infrastructure integration (Pulumi)
- `claude_code_config.json` - Claude Code configuration file
- `setup_mcp.sh` - Setup script for the MCP server
- `pyproject.toml` - Python project configuration

## Quick Setup

1. **Run the setup script:**
   ```bash
   ./setup_mcp.sh
   ```

2. **Configure Claude Code:**
   Copy the contents of `claude_code_config.json` to your Claude Code configuration file.

3. **Restart Claude Code** to load the new MCP server.

## Available MCP Tools

Once connected, you'll have access to these tools in Claude Code:

### `matillion_connect`
Test connection to your Matillion ETL instance.

### `matillion_get_projects`
Get a list of all projects in your Matillion instance.

### `matillion_get_jobs`
Get a list of jobs within a specific project.
- **Parameters:** `project_name` (string)

### `matillion_run_job`
Execute a Matillion ETL job.
- **Parameters:** 
  - `project_name` (string)
  - `job_name` (string)
  - `environment` (string, optional, default: "development")

### `matillion_get_job_status`
Check the status of a running job.
- **Parameters:** `task_id` (string)

## Configuration

The MCP server uses these environment variables:

- `MATILLION_URL`: Your Matillion instance URL (default: http://matillion-ada.prd2.healthsparq.com)
- `MATILLION_USER`: Your Matillion username (default: ubolisetti)

## Testing

### Basic Connection Test
```bash
python test_matillion_connection.py
```

### MCP Client Test
```bash
python mcp_matillion_client.py
```

### MCP Server Import Test
```bash
python -c "from matillion_mcp_server import MatillionMCPServer; print('Server ready')"
```

## Troubleshooting

### Connection Issues
- Verify that the Matillion instance is accessible
- Check network connectivity to the Matillion server
- Ensure the URL is correct and includes the protocol (http/https)

### MCP Server Issues
- Ensure all Python dependencies are installed: `pip install mcp httpx requests`
- Check that the server can import successfully
- Verify environment variables are set correctly

### Claude Code Integration
- Make sure Claude Code configuration includes the MCP server definition
- Restart Claude Code after configuration changes
- Check Claude Code logs for MCP connection errors

## Security Notes

- The current setup uses HTTP connection to Matillion
- Consider implementing authentication mechanisms for production use
- Environment variables should be properly secured in production environments
- Review and adjust the AWS IAM policies in `integrations.py` as needed

## Development

This MCP server is built using the official MCP Python SDK. To extend functionality:

1. Add new tools to the `setup_tools()` method in `MatillionMCPServer`
2. Implement corresponding handler methods
3. Test the new functionality with the client
4. Update this documentation

## AWS Integration

The `integrations.py` file contains Pulumi infrastructure code for AWS integration, including:
- IAM roles and policies for Matillion access
- Parameter Store configuration
- CloudWatch logging setup

To deploy the AWS resources:
```bash
pulumi up
```