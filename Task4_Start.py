import aws_cdk as cdk
from rearc_pip_stack import DataPipelineStack

app = cdk.App()
DataPipelineStack(app, "BlsDataPipelineStack", env=cdk.Environment())  # adjust env if needed
app.synth()