SELECT
    'Silver' LayerName,
    'claimPayments' TableName,
    sum(PaidAmount) TotalPaidAmount,
    sum(RecoveryAmount) TotalRecoveryAmount
 FROM [Insurance_LH].[Silver].[claimPayments]
UNION
SELECT
    'Gold' LayerName,
    'FactClaimPayment' TableName,
    sum(f.PaidAmount) TotalPaidAmount,
    sum(f.RecoveryAmount) TotalRecoveryAmount
 FROM [InsuranceDW].Gold.FactClaimPayment f



SELECT 
    'Silver' LayerName,
    'premiumTransactions' TableName,
	SUM([WrittenPremium]) WrittenPrem,
	SUM([FeeAmount]) FeeAmount,
	SUM([CommissionAmount]) AS Commission
FROM [Insurance_LH].[Silver].[premiumTransactions]
UNION
SELECT
    'Gold' LayerName,
    'FactPremiumTransaction' TableName,
    sum(f.[WrittenPremiumAmount]) TotalWrittenPrem,
    sum(f.FeeAmount) TotalfeeAmount,
    sum(f.CommissionAmount) TotalCommissionAmt
FROM [InsuranceDW].[Gold].[FactPremiumTransaction] f
