import cdk
from aws_cdk import (
    s3 as s3,
    aws_lambda as _lambda,
    aws_iam as iam,
    aws_events as events,
    aws_events_targets as targets,
    aws_sqs as sqs,
    aws_s3_notifications as s3n,
    Duration,
    Stack,
)
from constructs import Construct
import os

filePath = os.path.dirname(__file__)
assignmentDirRearc = os.path.join(filePath, "lambda")

class DataPipelineStack(Stack):
    def __init__(self, scope: Construct, construct_id: str, **kwargs):
        
        super().__init__(scope, construct_id, **kwargs)

        # importing the amazon buckets
        bls_bucket_name = os.getenv("s3_bucket_name")
        honolulu_bucket_name = os.getenv("task2_bucket_name")

        bls_bucket = s3.Bucket.from_bucket_name(self, "ImportedBlsBucket", bls_bucket_name)
        honolulu_bucket = s3.Bucket.from_bucket_name(self, "ImportedHonoluluBucket", honolulu_bucket_name)

        # providing relevant access. Blocking all the public access to stop the abuse
        s3.CfnPublicAccessBlock(
            self,
            "BlsPublicAccessBlock",
            bucket=bls_bucket.bucket_name,
            public_access_block_configuration={
                "blockPublicAcls": True,
                "ignorePublicAcls": True,
                "blockPublicPolicy": True,
                "restrictPublicBuckets": True,
            },
        )
        # providing relevant access. Blocking all the public access to stop the abuse
        s3.CfnPublicAccessBlock(
            self,
            "HonoluluPublicAccessBlock",
            bucket=honolulu_bucket.bucket_name,
            public_access_block_configuration={
                "blockPublicAcls": True,
                "ignorePublicAcls": True,
                "blockPublicPolicy": True,
                "restrictPublicBuckets": True,
            },
        )

        #SQS queue as requested in the assignment
        queue = sqs.Queue(self, "AssignmentQueue",
            visibility_timeout=Duration.seconds(1000),
            retention_period=Duration.days(7)
        )

        codePath = os.path.dirname(__file__)
        assignmentDirRearc = os.path.join(codePath, "lambda")

        #Lambda function for the first task
        ingestDelegateFirstTask = _lambda.Function(self, "IngestFunction_1",
            runtime=_lambda.Runtime.PYTHON_3_9,
            handler="Task1.lambda_Delegate",
            code=_lambda.Code.from_asset(assignmentDirRearc),
            timeout=Duration.minutes(5),
            memory_size=512,
            environment={
                "s3_bucket_name": bls_bucket.bucket_name,
                "rearc_file_prefix": "bls",
                "bls_endpoint": "https://download.bls.gov/pub/time.series/pr/",
            }
        )

        bls_bucket.grant_read_write(ingestDelegateFirstTask)
        bls_bucket.grant_put(ingestDelegateFirstTask)
        
        ingestDelegateFirstTask.add_to_role_policy(iam.PolicyStatement(
            actions=["s3:ListBucket"],
            resources=[bls_bucket.bucket_arn]
        ))
        #Lambda function for the second task
        ingestDelegateSecondTask = _lambda.Function(self, "IngestFunction_2",
            runtime=_lambda.Runtime.PYTHON_3_9,
            handler="Task2.lambda_Delegate",
            code=_lambda.Code.from_asset(assignmentDirRearc),
            timeout=Duration.minutes(5),
            memory_size=512,
            environment={
                "task2_bucket_name": honolulu_bucket.bucket_name,
                "task2_url": "https://honolulu-api.datausa.io/tesseract/data.jsonrecords?cube=acs_yg_total_population_1&drilldowns=Year%2CNation&locale=en&measures=Population",
                "task2_file_prefix": "honolulu"
            }
        )

        honolulu_bucket.grant_read_write(ingestDelegateSecondTask)
        honolulu_bucket.grant_put(ingestDelegateSecondTask)
        ingestDelegateSecondTask.add_to_role_policy(iam.PolicyStatement(
            actions=["s3:ListBucket"],
            resources=[honolulu_bucket.bucket_arn]
        ))

        # Schedule ingest lambda daily via EventBridge (once per day)
        rule = events.Rule(self, "Task1Rule",
            schedule=events.Schedule.rate(Duration.days(1))
        )

        #Adding the lambda to create a cron job
        rule.add_target(targets.LambdaFunction(handler=ingestDelegateFirstTask))
        # Adding the lambda to create a cron job
        rule.add_target(targets.LambdaFunction(handler=ingestDelegateSecondTask))

        prefixBLS = os.getenv("bls_file_prefix")
        prefixHonolulu = os.getenv("task2_file_prefix")
        
        bls_bucket.add_event_notification(s3.EventType.OBJECT_CREATED, s3n.SqsDestination(queue),
            s3.NotificationKeyFilter(prefix=prefixBLS)
        )
        honolulu_bucket.add_event_notification(s3.EventType.OBJECT_CREATED, s3n.SqsDestination(queue),
            s3.NotificationKeyFilter(prefix=prefixHonolulu)
        )
        # Task 3 lambda function
        analyticsDelegate = _lambda.Function(self, "AnalyticsFunction",
            runtime=_lambda.Runtime.PYTHON_3_9,
            handler="Task3.lambda_delegate",
            code=_lambda.Code.from_asset(assignmentDirRearc),
            timeout=Duration.minutes(5),
            memory_size=512
        )
        # Providing access to SQS queue
        queue.grant_consume_messages(analyticsDelegate)

        analyticsDelegate.add_event_source_mapping("QueueEventSource",
            event_source_arn=queue.queue_arn,
            batch_size=1,
            enabled=True
        )