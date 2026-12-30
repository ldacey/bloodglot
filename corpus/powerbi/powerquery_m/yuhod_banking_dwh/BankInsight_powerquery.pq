// BankInsight Power Query snippets.
// In Power BI Desktop: Get Data > SQL Server > localhost / BANKING_DWH_REPORTING.
// Or create blank queries and paste each block into Advanced Editor.

// Query name: DimDate
let
    Source = Sql.Database("localhost", "BANKING_DWH_REPORTING"),
    Data = Source{[Schema="PBI", Item="DimDate"]}[Data]
in
    Data

// Query name: DimBranch
let
    Source = Sql.Database("localhost", "BANKING_DWH_REPORTING"),
    Data = Source{[Schema="PBI", Item="DimBranch"]}[Data]
in
    Data

// Query name: DimCurrency
let
    Source = Sql.Database("localhost", "BANKING_DWH_REPORTING"),
    Data = Source{[Schema="PBI", Item="DimCurrency"]}[Data]
in
    Data

// Query name: DimPaymentChannel
let
    Source = Sql.Database("localhost", "BANKING_DWH_REPORTING"),
    Data = Source{[Schema="PBI", Item="DimPaymentChannel"]}[Data]
in
    Data

// Query name: DimFXProduct
let
    Source = Sql.Database("localhost", "BANKING_DWH_REPORTING"),
    Data = Source{[Schema="PBI", Item="DimFXProduct"]}[Data]
in
    Data

// Query name: DimCustomer
let
    Source = Sql.Database("localhost", "BANKING_DWH_REPORTING"),
    Data = Source{[Schema="PBI", Item="DimCustomer"]}[Data]
in
    Data

// Query name: DimAccount
let
    Source = Sql.Database("localhost", "BANKING_DWH_REPORTING"),
    Data = Source{[Schema="PBI", Item="DimAccount"]}[Data]
in
    Data

// Query name: FactAccountTransaction
let
    Source = Sql.Database("localhost", "BANKING_DWH_REPORTING"),
    Data = Source{[Schema="PBI", Item="FactAccountTransaction"]}[Data]
in
    Data

// Query name: FactPaymentTransaction
let
    Source = Sql.Database("localhost", "BANKING_DWH_REPORTING"),
    Data = Source{[Schema="PBI", Item="FactPaymentTransaction"]}[Data]
in
    Data

// Query name: FactFXTransaction
let
    Source = Sql.Database("localhost", "BANKING_DWH_REPORTING"),
    Data = Source{[Schema="PBI", Item="FactFXTransaction"]}[Data]
in
    Data

// Query name: CustomerRegistry
let
    Source = Sql.Database("localhost", "BANKING_DWH_REPORTING"),
    Data = Source{[Schema="PBI", Item="CustomerRegistry"]}[Data]
in
    Data

// Query name: DataQualityBatch
let
    Source = Sql.Database("localhost", "BANKING_DWH_REPORTING"),
    Data = Source{[Schema="PBI", Item="DataQualityBatch"]}[Data]
in
    Data
