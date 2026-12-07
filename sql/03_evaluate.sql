SELECT is_fraud,COUNT(*) n FROM fraud_detection.credit_card_transactions GROUP BY 1;
SELECT * FROM ML.EVALUATE(MODEL fraud_detection.fraud_logistic_model,TABLE fraud_detection.validation_data,STRUCT(0.5 AS threshold));
SELECT * FROM ML.CONFUSION_MATRIX(MODEL fraud_detection.fraud_logistic_model,TABLE fraud_detection.validation_data,STRUCT(0.5 AS threshold));
-- Run test only after choosing threshold on validation.
SELECT * FROM ML.EVALUATE(MODEL fraud_detection.fraud_logistic_model,TABLE fraud_detection.testing_data,STRUCT(0.5 AS threshold));
