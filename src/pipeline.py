import argparse, json, math
from datetime import datetime, timezone
from zoneinfo import ZoneInfo
import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
from google.cloud import bigquery, aiplatform

FEATURES='amount transaction_hour day_of_week is_weekend is_night_transaction merchant_category transaction_type device_type is_international distance_from_home_km is_different_city customer_avg_amount amount_to_avg_ratio transactions_last_24h'.split()
RAW='transaction_id customer_id transaction_timestamp amount merchant_category transaction_type customer_city transaction_city device_type is_international distance_from_home_km'.split()

def score(pred):
    if 'predicted_is_fraud_probs' in pred:
        for item in pred['predicted_is_fraud_probs']:
            if isinstance(item,dict) and str(item['label'])=='1': return float(item['prob'])
    for labels, scores in [('classes','scores'),('labels','probabilities'),('predicted_is_fraud_labels','predicted_is_fraud_probs'),('is_fraud_values','is_fraud_probs')]:
        if labels in pred and scores in pred:
            for label,value in zip(pred[labels],pred[scores]):
                if str(label)=='1': return float(value)
    raise ValueError(f'Unrecognized serving response: {pred}')

class Process(beam.DoFn):
    def __init__(self,project,region,endpoint,threshold):
        self.project=project; self.region=region; self.endpoint_id=endpoint; self.threshold=threshold
    def setup(self):
        self.bq=bigquery.Client(project=self.project,location='US')
        self.endpoint=aiplatform.Endpoint(f'projects/{self.project}/locations/{self.region}/endpoints/{self.endpoint_id}')
    def process(self,message):
        stage='parse'
        try:
            raw=json.loads(message.decode()); row={k:raw[k] for k in RAW}
            ts=datetime.fromisoformat(row['transaction_timestamp'].replace('Z','+00:00'))
            if ts.tzinfo is None: raise ValueError('Timestamp must include timezone')
            for k in ('amount','distance_from_home_km'):
                row[k]=float(row[k]);
                if not math.isfinite(row[k]) or row[k]<0: raise ValueError(k)
            if row['amount']<=0 or row['is_international'] not in (0,1): raise ValueError('Invalid transaction')
            stage='history'; base=f'{self.project}.fraud_detection'
            query=f'''WITH history AS (
              SELECT transaction_id,amount,transaction_timestamp FROM `{base}.credit_card_transactions` WHERE customer_id=@cid AND transaction_timestamp<@ts
              UNION ALL
              SELECT transaction_id,amount,transaction_timestamp FROM `{base}.unique_predictions` WHERE customer_id=@cid AND transaction_timestamp<@ts
            ), dedup AS (SELECT * FROM history WHERE transaction_id!=@tid QUALIFY ROW_NUMBER() OVER(PARTITION BY transaction_id ORDER BY transaction_timestamp)=1), stats AS (SELECT AVG(amount) avg_amount, COUNTIF(transaction_timestamp>=TIMESTAMP_SUB(@ts,INTERVAL 24 HOUR)) recent FROM dedup)
            SELECT COALESCE(avg_amount,average_transaction_amount) avg_amount,recent FROM `{base}.customers` CROSS JOIN stats WHERE customer_id=@cid'''
            cfg=bigquery.QueryJobConfig(query_parameters=[bigquery.ScalarQueryParameter('cid','STRING',row['customer_id']),bigquery.ScalarQueryParameter('tid','STRING',row['transaction_id']),bigquery.ScalarQueryParameter('ts','TIMESTAMP',ts)])
            h=next(iter(self.bq.query(query,job_config=cfg).result(timeout=60)),None)
            if h is None: raise ValueError('Unknown customer')
            stage='features'; local=ts.astimezone(ZoneInfo('Asia/Kolkata')); avg=float(h.avg_amount)
            row.update(transaction_hour=local.hour,day_of_week=local.strftime('%A'),is_weekend=int(local.weekday()>=5),is_night_transaction=int(local.hour<6),is_different_city=int(row['customer_city']!=row['transaction_city']),customer_avg_amount=round(avg,2),amount_to_avg_ratio=round(row['amount']/avg,2),transactions_last_24h=int(h.recent))
            stage='prediction'; response=self.endpoint.predict(instances=[{k:row[k] for k in FEATURES}]); prob=score(response.predictions[0])
            if not 0<=prob<=1: raise ValueError('Invalid score')
            flag=int(prob>=self.threshold)
            row.update(predicted_is_fraud=flag,fraud_probability=prob,risk_level='LOW' if not flag else 'CRITICAL' if prob>=.9 else 'HIGH' if prob>=.7 else 'MEDIUM',prediction_timestamp=datetime.now(timezone.utc).isoformat(),model_version=str(getattr(response,'model_version_id',None) or response.deployed_model_id))
            yield row
        except Exception as e:
            yield beam.pvalue.TaggedOutput('errors',dict(stage=stage,error=str(e),message=message.decode(errors='replace')))

def encode(row): return json.dumps(row,default=str).encode()
def main():
    p=argparse.ArgumentParser(); p.add_argument('--app_project',required=True); p.add_argument('--endpoint_id',required=True); p.add_argument('--app_region',default='us-central1'); p.add_argument('--threshold',type=float,default=.5); a,rest=p.parse_known_args()
    project=a.app_project; prefix=f'projects/{project}'
    with beam.Pipeline(options=PipelineOptions(rest,streaming=True)) as pipe:
        out=(pipe | 'Read' >> beam.io.ReadFromPubSub(subscription=f'{prefix}/subscriptions/credit-card-transactions-sub',id_label='transaction_id') | 'Process' >> beam.ParDo(Process(project,a.app_region,a.endpoint_id,a.threshold)).with_outputs('errors',main='valid'))
        writes=out.valid | 'Store' >> beam.io.WriteToBigQuery(f'{project}:fraud_detection.transaction_predictions',create_disposition='CREATE_NEVER',write_disposition='WRITE_APPEND',method='STREAMING_INSERTS',insert_retry_strategy='RETRY_ON_TRANSIENT_ERROR')
        out.valid | 'Fraud only' >> beam.Filter(lambda r:r['predicted_is_fraud']==1) | 'Encode alerts' >> beam.Map(encode) | 'Alerts' >> beam.io.WriteToPubSub(f'{prefix}/topics/fraud-alerts')
        errors=writes.failed_rows_with_errors | 'Format write errors' >> beam.Map(lambda e:dict(stage='bigquery_write',error=str(e)))
        (out.errors,errors) | 'Merge errors' >> beam.Flatten() | 'Encode errors' >> beam.Map(encode) | 'Errors' >> beam.io.WriteToPubSub(f'{prefix}/topics/fraud-processing-errors')
if __name__=='__main__': main()
