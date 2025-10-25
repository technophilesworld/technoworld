from fastapi import FastAPI, HTTPException, Header
from fastapi.middleware.cors import CORSMiddleware
from typing import List, Optional, Dict
from pydantic import BaseModel
import boto3
import os
from dotenv import load_dotenv
from state_manager import StateManager
from state_management import StateData
from connections import ConnectionManager, Connection, ConnectionBase
from datetime import datetime

load_dotenv()

app = FastAPI(title="EKS Cluster Manager")

# Initialize managers
state_manager = StateManager(base_path="cluster_states")
state_data = StateData()
connection_manager = ConnectionManager(storage_path="connections")

# Configure CORS
app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:3000"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
    expose_headers=["*"]
)

# AWS client will be created per-request based on the user's credentials

class ClusterRequest(BaseModel):
    name: str
    region: str
    nodeGroupName: str
    instanceType: str = "t3.medium"
    desiredNodes: int = 2
    minNodes: int = 1
    maxNodes: int = 3

class ClusterResponse(BaseModel):
    name: str
    status: str
    accountId: str
    region: str
    version: str
    endpoint: Optional[str] = None
    stateStatus: str
    createdAt: datetime
    deletedAt: Optional[datetime] = None
    deletedBy: Optional[str] = None  # 'aws-console' or 'tool'

@app.get("/")
async def root():
    return {"message": "EKS Cluster Management API"}

@app.post("/clusters", response_model=ClusterResponse)
async def create_cluster(cluster: ClusterRequest, x_user_email: str = Header(...)):
    try:
        # Get AWS client with user's credentials
        eks_client = await connection_manager.get_aws_client(x_user_email)
        if not eks_client:
            raise HTTPException(
                status_code=400,
                detail="No valid AWS connection found. Please add AWS credentials in the Connectors section."
            )

        # Create initial state before creating the cluster
        initial_state = state_data.create_initial_state(cluster.dict(), x_user_email)
        state_manager.save_cluster_state(x_user_email, cluster.name, initial_state)

        # Create cluster in AWS
        response = eks_client.create_cluster(
            name=cluster.name,
            version='1.27',
            roleArn=os.getenv('EKS_CLUSTER_ROLE_ARN'),
            resourcesVpcConfig={
                'subnetIds': os.getenv('SUBNET_IDS', '').split(','),
                'endpointPublicAccess': True,
                'endpointPrivateAccess': False
            }
        )

        # Update state with AWS response
        aws_details = {
            "status": response['cluster']['status'],
            "version": response['cluster']['version'],
            "endpoint": response['cluster'].get('endpoint'),
            "aws_response": response['cluster']
        }
        updated_state = state_data.record_state_change(initial_state, "create", aws_details)
        state_manager.save_cluster_state(x_user_email, cluster.name, updated_state)
        
        return ClusterResponse(
            name=response['cluster']['name'],
            status=response['cluster']['status'],
            endpoint=response['cluster'].get('endpoint'),
            version=response['cluster'].get('version'),
            stateStatus='synced'
        )
    except Exception as e:
        # Record failed state
        if 'initial_state' in locals():
            failed_state = state_data.record_state_change(
                initial_state,
                "create_failed",
                {"error": str(e)}
            )
            state_manager.save_cluster_state(x_user_email, cluster.name, failed_state)
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/clusters", response_model=List[ClusterResponse])
async def list_clusters(x_user_email: str = Header(...)):
    try:
        # Get AWS client with user's credentials
        eks_client = await connection_manager.get_aws_client(x_user_email)
        if not eks_client:
            raise HTTPException(
                status_code=400,
                detail="No valid AWS connection found. Please add AWS credentials in the Connectors section."
            )

        response = eks_client.list_clusters()
        clusters = []
        
        # Get the active connection and AWS account ID
        connection = await connection_manager.get_active_connection(x_user_email)
        if not connection:
            raise HTTPException(status_code=400, detail="No active connection found")
            
        sts_client = boto3.client('sts',
            aws_access_key_id=connection.access_key,
            aws_secret_access_key=connection.secret_key,
            region_name=connection.region
        )
        account_id = sts_client.get_caller_identity()['Account']

        # Get all local states first (including recently deleted)
        all_states = state_manager.list_cluster_states(x_user_email)
        current_time = datetime.utcnow()

        for state in all_states:
            cluster_name = state.get('name')
            if not cluster_name:
                continue

            # Skip clusters deleted more than 7 days ago
            if state.get('deletedAt'):
                deleted_at = datetime.fromisoformat(state['deletedAt'])
                if (current_time - deleted_at).days > 7:
                    continue

            try:
                # Try to get cluster info from AWS
                cluster_info = eks_client.describe_cluster(name=cluster_name)['cluster']
                aws_state = {
                    "status": cluster_info['status'],
                    "endpoint": cluster_info.get('endpoint'),
                    "version": cluster_info.get('version'),
                    "aws_response": cluster_info
                }
                
                # Compare states
                try:
                    comparison = state_data.compare_states(state, aws_state)
                    state_status = comparison['status']
                except Exception:
                    state_status = 'unknown'
                
                clusters.append(
                    ClusterResponse(
                        name=cluster_info['name'],
                        status=cluster_info['status'],
                        accountId=account_id,
                        region=cluster_info['arn'].split(':')[3],
                        version=cluster_info['version'],
                        endpoint=cluster_info.get('endpoint'),
                        stateStatus=state_status,
                        createdAt=state.get('createdAt', datetime.utcnow()),
                        deletedAt=state.get('deletedAt'),
                        deletedBy=state.get('deletedBy')
                    )
                )
            except eks_client.exceptions.ResourceNotFoundException:
                # Cluster not found in AWS but exists in our state
                if not state.get('deletedAt'):
                    # Mark as deleted by AWS console if not already marked as deleted
                    state['deletedAt'] = current_time.isoformat()
                    state['deletedBy'] = 'aws-console'
                    state_manager.save_cluster_state(x_user_email, cluster_name, state)
                
                clusters.append(
                    ClusterResponse(
                        name=cluster_name,
                        status='NOT_AVAILABLE',
                        accountId=account_id,
                        region=state.get('region', 'unknown'),
                        version=state.get('version', 'unknown'),
                        endpoint=None,
                        stateStatus='deleted',
                        createdAt=datetime.fromisoformat(state['createdAt']) if state.get('createdAt') else datetime.utcnow(),
                        deletedAt=datetime.fromisoformat(state['deletedAt']) if state.get('deletedAt') else None,
                        deletedBy=state.get('deletedBy')
                    )
                )
        
        return clusters
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.delete("/clusters/{cluster_name}")
async def delete_cluster(cluster_name: str, x_user_email: str = Header(...)):
    try:
        # Get AWS client with user's credentials
        eks_client = await connection_manager.get_aws_client(x_user_email)
        if not eks_client:
            raise HTTPException(
                status_code=400,
                detail="No valid AWS connection found. Please add AWS credentials in the Connectors section."
            )

        # Get current state before deletion
        current_state = state_manager.get_cluster_state(x_user_email, cluster_name)
        if current_state:
            # Record deletion in state
            updated_state = state_data.record_state_change(
                current_state,
                "delete_initiated",
                {"timestamp": datetime.utcnow().isoformat()}
            )
            state_manager.save_cluster_state(x_user_email, cluster_name, updated_state)
        
        # Delete from AWS
        eks_client.delete_cluster(name=cluster_name)
        
        # Keep state file for history but mark as deleted
        if current_state:
            final_state = state_data.record_state_change(
                updated_state,
                "deleted",
                {"timestamp": datetime.utcnow().isoformat()}
            )
            state_manager.save_cluster_state(x_user_email, cluster_name, final_state)
        
        return {"message": f"Cluster {cluster_name} deletion initiated"}
    except Exception as e:
        if 'current_state' in locals() and 'updated_state' in locals():
            failed_state = state_data.record_state_change(
                updated_state,
                "delete_failed",
                {"error": str(e)}
            )
            state_manager.save_cluster_state(x_user_email, cluster_name, failed_state)
        raise HTTPException(status_code=500, detail=str(e))

@app.post("/clusters/{cluster_name}/sync")
async def sync_cluster_state(cluster_name: str, x_user_email: str = Header(...)):
    try:
        # Get AWS client with user's credentials
        eks_client = await connection_manager.get_aws_client(x_user_email)
        if not eks_client:
            raise HTTPException(
                status_code=400,
                detail="No valid AWS connection found. Please add AWS credentials in the Connectors section."
            )

        # Get current AWS state
        cluster_info = eks_client.describe_cluster(name=cluster_name)['cluster']
        aws_state = {
            "status": cluster_info['status'],
            "endpoint": cluster_info.get('endpoint'),
            "version": cluster_info.get('version'),
            "aws_response": cluster_info
        }
        
        # Get current local state
        current_state = state_manager.get_cluster_state(x_user_email, cluster_name)
        if current_state:
            # Update existing state
            updated_state = state_data.record_state_change(
                current_state,
                "sync",
                {"aws_state": aws_state}
            )
        else:
            # Create new state if none exists
            updated_state = state_data.record_state_change(
                {"name": cluster_name},
                "initial_sync",
                {"aws_state": aws_state}
            )
        
        # Save updated state
        state_manager.save_cluster_state(x_user_email, cluster_name, updated_state)
        
        return {"message": "State synchronized successfully"}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.post("/api/connections/test")
async def test_connection(connection: ConnectionBase):
    try:
        is_valid, message, account_id = await connection_manager.test_connection(connection)
        if is_valid:
            return {"status": "success", "message": message, "accountId": account_id}
        raise HTTPException(status_code=400, detail=message)
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))

@app.post("/api/connections", response_model=Connection)
async def create_connection(connection: ConnectionBase, x_user_email: str = Header(...)):
    try:
        return await connection_manager.create_connection(connection, x_user_email)
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))

@app.get("/api/connections", response_model=List[Connection])
async def list_connections(x_user_email: str = Header(...)):
    try:
        return await connection_manager.list_connections(x_user_email)
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))

@app.delete("/api/connections/{connection_id}")
async def delete_connection(connection_id: str):
    try:
        if await connection_manager.delete_connection(connection_id):
            return {"status": "success"}
        raise HTTPException(status_code=404, detail="Connection not found")
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))

@app.get("/api/connections/status", response_model=List[Dict])
async def check_connections_status(x_user_email: str = Header(...)):
    try:
        connections = await connection_manager.list_connections(x_user_email)
        if not connections:
            return []
            
        status_list = []
        for conn in connections:
            is_valid, message, account_id = await connection_manager.test_connection(conn)
            status_list.append({
                "id": conn.id,
                "status": "connected" if is_valid else "disconnected",
                "message": message,
                "accountId": account_id if is_valid else None
            })
        
        return status_list
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/api/aws/regions/{account_id}")
async def get_aws_regions(account_id: str, x_user_email: str = Header(...)):
    try:
        # Get user's connection
        connection = await connection_manager.get_active_connection(x_user_email)
        if not connection:
            raise HTTPException(status_code=400, detail="No active connection found")

        print(f"Debug: Found connection for {x_user_email}")
        print(f"Debug: Access Key starts with: {connection.accessKey[:4] if connection.accessKey else 'None'}")
        
        try:
            # Create AWS client
            client = boto3.client('ec2',
                aws_access_key_id=connection.accessKey,
                aws_secret_access_key=connection.secretKey,
                region_name='us-east-1'  # Use a default region to list all regions
            )
            print("Debug: Created EC2 client successfully")
            
            # Test credentials with a simple STS call first
            sts = boto3.client('sts',
                aws_access_key_id=connection.accessKey,
                aws_secret_access_key=connection.secretKey,
                region_name='us-east-1'
            )
            account_info = sts.get_caller_identity()
            print(f"Debug: Successfully authenticated as account {account_info['Account']}")
            
            # Get list of regions
            regions = client.describe_regions()['Regions']
            return [region['RegionName'] for region in regions]
            
        except Exception as aws_error:
            print(f"Debug: AWS Error - {str(aws_error)}")
            raise HTTPException(status_code=500, detail=f"AWS Error: {str(aws_error)}")
            
    except Exception as e:
        print(f"Debug: General Error - {str(e)}")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/api/aws/vpcs/{account_id}/{region}")
async def get_aws_vpcs(account_id: str, region: str, x_user_email: str = Header(...)):
    try:
        # Get user's connection
        connection = await connection_manager.get_active_connection(x_user_email)
        if not connection:
            raise HTTPException(status_code=400, detail="No active connection found")

        # Create AWS client for EC2 in the specified region
        client = boto3.client('ec2',
            aws_access_key_id=connection.accessKey,
            aws_secret_access_key=connection.secretKey,
            region_name=region
        )
        
        # Get list of VPCs
        response = client.describe_vpcs()
        vpcs = []
        for vpc in response['Vpcs']:
            name = ''
            if 'Tags' in vpc:
                for tag in vpc['Tags']:
                    if tag['Key'] == 'Name':
                        name = tag['Value']
                        break
                        
            vpc_info = {
                'id': vpc['VpcId'],
                'cidr': vpc['CidrBlock'],
                'name': name or vpc['VpcId'],
                'isDefault': vpc.get('IsDefault', False)
            }
            vpcs.append(vpc_info)
            
        return vpcs
    except Exception as e:
        print(f"Debug: Error fetching VPCs - {str(e)}")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/api/aws/zones/{account_id}/{region}")
async def get_aws_availability_zones(account_id: str, region: str, x_user_email: str = Header(...)):
    try:
        # Get user's connection
        connection = await connection_manager.get_active_connection(x_user_email)
        if not connection:
            raise HTTPException(status_code=400, detail="No active connection found")

        print(f"Debug: Getting AZs for region {region}")
        
        # Create AWS client for EC2 in the specified region
        client = boto3.client('ec2',
            aws_access_key_id=connection.accessKey,
            aws_secret_access_key=connection.secretKey,
            region_name=region
        )
        
        # Get list of availability zones
        response = client.describe_availability_zones(
            Filters=[
                {
                    'Name': 'region-name',
                    'Values': [region]
                },
                {
                    'Name': 'state',
                    'Values': ['available']
                }
            ]
        )
        
        zones = []
        for zone in response['AvailabilityZones']:
            zone_info = {
                'id': zone['ZoneId'],
                'name': zone['ZoneName'],
                'state': zone['State'],
                'region': zone['RegionName']
            }
            zones.append(zone_info)
            
        print(f"Debug: Found {len(zones)} availability zones")
        return zones
        
    except Exception as e:
        print(f"Debug: Error fetching availability zones - {str(e)}")
        raise HTTPException(status_code=500, detail=str(e))
