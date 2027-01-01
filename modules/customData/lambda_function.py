import json
import boto3
import os
import re
from botocore.config import Config

#s3_client = boto3.client('s3', region_name='ap-southeast-2', endpoint_url='https://s3.ap-southeast-2.amazonaws.com')
bucket_name = os.environ['BUCKET_NAME']
region_name = os.environ['REGION_NAME']

s3_client = boto3.client('s3', region_name=region_name, endpoint_url=f'https://s3.{region_name}.amazonaws.com',
                         config=Config(signature_version='s3v4'))

def _require_new_object(request, **kwargs):
    # Bind this header into the signature, including on older SDK service models.
    request.headers['If-None-Match'] = '*'


s3_client.meta.events.register('before-sign.s3.PutObject', _require_new_object)

def lambda_handler(event, context):
    try:
        # Extract file name and type from the event
        if event['httpMethod'] == 'GET' and 'queryStringParameters' in event:

            action = event['queryStringParameters'].get('action', '')
            print(action)

            if action == 'generate_presigned_url':

                file_name = event['queryStringParameters']['file_name']
                file_type = event['queryStringParameters']['file_type']
                if not re.fullmatch(r'[^/\\\x00-\x1f]+\.fna\.gz', file_name):
                    return {'statusCode': 400, 'body': json.dumps({'error': 'Expected a .fna.gz filename'}),
                            'headers': {'Access-Control-Allow-Origin': '*'}}

                base_name, _ = os.path.splitext(file_name)
                folder_name = base_name

                presigned_url = s3_client.generate_presigned_url('put_object',
                                                            Params={'Bucket': bucket_name, 
                                                                    'Key':   folder_name + '/' + 'fasta/' + file_name, 
                                                                    'ContentType': file_type},
                                                            ExpiresIn=3600)
                
            # Return the presigned URL as part of the response
                return {
                    'statusCode': 200,
                    'body': json.dumps({
                        'url': presigned_url,
                    }),
                    'headers': {
                        'Content-Type': 'application/json',
                        'Access-Control-Allow-Origin': '*',
                        'Access-Control-Allow-Methods': 'GET, POST, OPTIONS',
                        'Access-Control-Allow-Headers': 'Content-Type'
                    }
                }
            
            elif action == 'list_data':


                pages = s3_client.get_paginator('list_objects_v2').paginate(Bucket=bucket_name, Delimiter='/')
                filtered_objects = [p['Prefix'].rstrip('/') for page in pages
                                    for p in page.get('CommonPrefixes', []) if p['Prefix'].endswith('.fna/')]
                print("Top-level custom directories:", filtered_objects)

                return {
                    'statusCode': 200,
                    'body': json.dumps({'object_keys': filtered_objects}),
                    'headers': {
                        'Content-Type': 'application/json',
                        'Access-Control-Allow-Origin': '*',
                        'Access-Control-Allow-Methods': 'GET, POST, OPTIONS',
                        'Access-Control-Allow-Headers': 'Content-Type'
                    }
                }

    
    except Exception as e:
        print("There is an error")

        return {
            'statusCode': 500,
            'body': json.dumps({
                'error': str(e)
            }),
            'headers': {
                'Content-Type': 'application/json',
                'Access-Control-Allow-Origin': '*',
                'Access-Control-Allow-Methods': 'GET, POST, OPTIONS',
                'Access-Control-Allow-Headers': 'Content-Type'
                
            }
        }
