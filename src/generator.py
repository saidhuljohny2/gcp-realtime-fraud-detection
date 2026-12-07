import argparse, json, random, time, uuid
from datetime import datetime, timezone
from google.cloud import bigquery, pubsub_v1

def main():
    p=argparse.ArgumentParser(); p.add_argument('--project',required=True); p.add_argument('--count',type=int,default=100); p.add_argument('--interval',type=float,default=2); a=p.parse_args()
    customers=list(bigquery.Client(project=a.project,location='US').query(f'SELECT * FROM `{a.project}.fraud_detection.customers`').result())
    pub=pubsub_v1.PublisherClient(); topic=pub.topic_path(a.project,'credit-card-transactions')
    for _ in range(a.count):
        c=random.choice(customers); suspicious=random.random()<.1
        kind='Online' if suspicious else random.choice(['Online','POS','ATM'])
        international=int(random.random()<(.4 if suspicious else .03)); distance=round(random.uniform(100,2000) if suspicious else random.uniform(0,150),2)
        row=dict(transaction_id='TXN-'+uuid.uuid4().hex,customer_id=c.customer_id,transaction_timestamp=datetime.now(timezone.utc).isoformat(),amount=round(random.uniform(10000,100000) if suspicious else random.uniform(50,50+3*c.average_transaction_amount),2),merchant_category=random.choice(['Grocery','Electronics','Shopping','Restaurant','Fuel','Travel','Entertainment']),transaction_type=kind,customer_city=c.customer_city,transaction_city='Dubai' if international else c.customer_city if distance<50 else 'Pune',device_type={'POS':'POS Terminal','ATM':'ATM Machine'}.get(kind,random.choice(['Mobile','Desktop','Tablet'])),is_international=international,distance_from_home_km=distance)
        print(pub.publish(topic,json.dumps(row).encode(),transaction_id=row['transaction_id']).result(timeout=30),row)
        time.sleep(a.interval)
if __name__=='__main__': main()
