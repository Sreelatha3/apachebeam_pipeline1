'''Apache Beam SDK supports the python from 3.8-3.12 versions. So create a virtual env using the virutal env to install python 3.12 '''

'''a key is generated from service account in google cloud service which is used to authenticate the gcp services, the file is named as gcs_acc_service_key.json'''
# step 1: use the commnd beam_env\Scripts\activate to activate the virtual env beam_env
# step 2: install the apache beam sdk using pip install apache-beam[gcp] to run gcp cloud dataflow jobs
import regex as re
import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
import os


os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = r'D:\Dev\beampipeline\beam_env\gcs_acc_service_key.json'

input_file = 'gs://dataflow-samples/shakespeare/kinglear.txt'
output_path = 'gs://wordcount-bucket-sree/output/counts'

#step 3: define the pipeline options
beam_options=PipelineOptions(
    runner='DataflowRunner', #runner can be DirectRunner or DataflowRunner 
    project='myproject-4d4c3', #tthis is the gcp project id can be found in the gcp console
    job_name='wordcount-job-nov6', # any unique name for the job
    region= 'us-central1', #region where the dataflow job will run
    temp_location='gs://wordcount-bucket-sree/temp', #gcs bucket for temp files can be existing or a new one
)

# step 4: creating a pipeline using the options
with beam.Pipeline(options=beam_options) as p:
    (
        p
        | beam.io.ReadFromText(input_file)
        | 'ExtractWords' >> beam.FlatMap(lambda x: re.findall(r'[A-Za-z\']+', x))
        | beam.combiners.Count.PerElement()
        | beam.MapTuple(lambda word, count: '%s: %s' % (word, count))
        | beam.io.WriteToText(output_path)
    )

