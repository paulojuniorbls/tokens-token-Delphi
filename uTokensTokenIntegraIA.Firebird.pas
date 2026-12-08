unit uTokensTokenIntegraIA.Firebird;

interface

uses
  System.SysUtils,
  System.Classes,
  System.Generics.Collections,
  System.JSON,
  Data.DB,
  FireDAC.Stan.Intf,
  FireDAC.Stan.Option,
  FireDAC.Stan.Error,
  FireDAC.Stan.Def,
  FireDAC.Stan.Pool,
  FireDAC.Stan.Async,
  FireDAC.Stan.Param,
  FireDAC.DatS,
  FireDAC.Phys.Intf,
  FireDAC.DApt.Intf,
  FireDAC.DApt,
  FireDAC.Phys,
  FireDAC.Phys.FB,
  FireDAC.Phys.FBDef,
  FireDAC.Comp.DataSet,
  FireDAC.Comp.Client,
  uTokensTokenIntegraIA.LLM;

const
  TOKENSTOKEN_FB_DEFAULT_SERVER             = 'localhost';
  TOKENSTOKEN_FB_DEFAULT_PORT               = 3050;
  TOKENSTOKEN_FB_DEFAULT_USER               = 'SYSDBA';
  TOKENSTOKEN_FB_DEFAULT_PASS               = 'masterkey';
  TOKENSTOKEN_FB_DEFAULT_CHARSET             = 'WIN1252';
  TOKENSTOKEN_FB_DEFAULT_MAX_QUERY_ROWS      = 100;
  TOKENSTOKEN_FB_DEFAULT_MAX_FIELD_TEXT_LEN  = 1024;
  TOKENSTOKEN_FB_DEFAULT_MAX_TOOL_ITERATIONS = 30;

type
  ETokensTokenFirebirdAIException = class(Exception);

  TTokensTokenFirebirdConfig = record
    Server: string;
    Port: Integer;
    Database: string;
    UserName: string;
    Password: string;
    CharacterSet: string;
    VendorLib: string;
    class function CreateDefault(const ADatabasePath: string = ''): TTokensTokenFirebirdConfig; static;
  end;

  TTokensTokenKnowledgeArticle = record
    Code: string;
    Title: string;
    Summary: string;
    LinkedTables: string;
    Content: string;
  end;

  TTokensTokenCachedTableSchema = record
    ObjectName: string;
    ObjectKind: string;
    CompactSignature: string;
  end;

  TTokensTokenExecutedQueryInfo = record
    SQL: string;
    Purpose: string;
    ColumnsList: string;
    RowsReturned: Integer;
    MaxRowsLimit: Integer;
    HasMoreRows: Boolean;
  end;

  TTokensTokenAgentSessionState = record
    ConversationSummary: string;
    CachedSchemas: TArray<TTokensTokenCachedTableSchema>;
    ActiveArticleCodes: TArray<string>;
    LastQueries: TArray<TTokensTokenExecutedQueryInfo>;
  end;

  TTokensTokenFBAgentLogProc = reference to procedure(const ALogMessage: string);

  TTokensTokenFBAgentDebugKind = (
    adkSystem,
    adkThinking,
    adkToolCall,
    adkToolResult,
    adkToolError,
    adkError
  );

  TTokensTokenFBAgentDebugProc = reference to procedure(AKind: TTokensTokenFBAgentDebugKind;
    const ATitle, ADetails: string);

  /// <summary>
  ///   Agente de integração entre TTokensTokenLLMClient e banco de dados Firebird (2.5 a 5.0+) via FireDAC.
  ///   Detecta dinamicamente a versão do servidor conectado e opera exclusivamente em transações READ-ONLY.
  /// </summary>
  TTokensTokenFirebirdAIAgent = class
  private
    FLLM: TTokensTokenLLMClient;
    FOwnsLLM: Boolean;
    FConfig: TTokensTokenFirebirdConfig;
    FConnection: TFDConnection;
    FReadOnlyTx: TFDTransaction;
    FCachedTableNames: TStringList;
    FCachedViewNames: TStringList;
    FCachedSelectableProcs: TStringList;
    FCachedAllProcs: TStringList;
    FSchemaLoaded: Boolean;
    FEngineVersion: string;
    FEngineMajor: Integer;
    FEngineMinor: Integer;
    FDefaultCharset: string;
    FResolvedVendorLib: string;
    FInspectedTables: TStringList;
    FCachedSessionSchemas: TList<TTokensTokenCachedTableSchema>;
    FCachedArticleCodes: TStringList;
    FLastTurnQueries: TList<TTokensTokenExecutedQueryInfo>;
    FCurrentTurnQueries: TList<TTokensTokenExecutedQueryInfo>;
    FAllowedTables: TStringList;
    FEnforceSchemaInspection: Boolean;
    FMaxQueryRows: Integer;
    FMaxToolIterations: Integer;
    FMaxFieldTextLength: Integer;
    FExtraBusinessRules: string;
    FArticles: TList<TTokensTokenKnowledgeArticle>;
    FOnDebugLog: TTokensTokenFBAgentDebugProc;

    procedure EmitDebug(AKind: TTokensTokenFBAgentDebugKind; const ATitle: string;
      const ADetails: string = '');
    class function FormatDebugJSON(const ARawJSON: string; AMaxLen: Integer = 4000): string; static;

    procedure ApplyConnectionConfig;
    procedure EnsureConnected;
    procedure ClearSchemaCacheLists;
    procedure LoadTableCacheIfNeeded;
    function GetEngineLabel: string;
    function IsTableAllowed(const ATableName: string): Boolean;
    function IsKnownSchemaObject(const AName: string): Boolean;
    procedure ValidateTablesWereInspected(const ASQL: string);
    procedure UpsertSessionCachedSchema(const AObjectName, AObjectKind,
      ACompactSignature: string);
    procedure TouchSessionArticleCode(const ACode: string);
    procedure SyncInspectedTablesFromSessionSchemas;
    procedure ClearSessionContextMemory;
    function BuildSystemPrompt: string;
    procedure RegisterFirebirdTools;

    function ExecuteToolCall(const AToolCall: TTokensTokenLLMToolCall;
      const AOnStepLog: TTokensTokenFBAgentLogProc): string;
    function ToolConsultarArtigoERP(const AArgsJSON: string;
      const AOnStepLog: TTokensTokenFBAgentLogProc): string;
    function ToolBuscarTabelasOuColunas(const AArgsJSON: string;
      const AOnStepLog: TTokensTokenFBAgentLogProc): string;
    function ToolObterEstruturaTabelas(const AArgsJSON: string;
      const AOnStepLog: TTokensTokenFBAgentLogProc): string;
    function ToolExecutarSelect(const AArgsJSON: string;
      const AOnStepLog: TTokensTokenFBAgentLogProc): string;

    class procedure BuildConnectionParams(const AConfig: TTokensTokenFirebirdConfig;
      AParams: TStrings; out AVendorLib: string); static;
    class function FormatFirebirdFieldType(ATypeCode, ASubType, ACharLen,
      APrecision, AScale: Integer): string; static;
    class procedure ValidateReadOnlySQL(const ASQL: string; AEngineMajor: Integer = 2;
      const AEngineVersion: string = ''); static;
    class procedure ValidateFirebirdSyntax(const ACleanSQL: string; AEngineMajor: Integer;
      const AEngineVersion: string = ''); static;
    class function StripCommentsAndStrings(const ASQL: string;
      AKeepQuotedIdentifiers: Boolean = False): string; static;
    class function ContainsForbiddenKeyword(const ACleanSQL: string;
      out AKeyword: string): Boolean; static;
  public
    constructor Create(ALLMClient: TTokensTokenLLMClient; AOwnsLLMClient: Boolean = False);
    destructor Destroy; override;

    class procedure ParseEngineVersion(const AVersionStr: string; out AMajor, AMinor: Integer); static;
    class function ResolveBestVendorLib(const ACustomVendorLib: string = ''): string; static;
    class function TryProbeServerVersion(const AConfig: TTokensTokenFirebirdConfig;
      out AEngineVersion, ADefaultCharset: string): Boolean; static;

    procedure ConfigureDatabase(const AConfig: TTokensTokenFirebirdConfig);
    procedure ConfigureFromConnection(ASourceConnection: TFDConnection);
    procedure Disconnect;
    procedure RefreshSchemaCache;
    procedure ClearConversation;
    function GetInspectedTables: TArray<string>;
    procedure SetInspectedTables(const ATables: TArray<string>);
    function ExportSessionState: TTokensTokenAgentSessionState;
    procedure ImportSessionState(const AState: TTokensTokenAgentSessionState);
    procedure SetArticles(const AArticles: TArray<TTokensTokenKnowledgeArticle>);
    function GetArticles: TArray<TTokensTokenKnowledgeArticle>;
    procedure ClearArticles;

    procedure TestConnection(out ATableCount: Integer; out AServerInfo: string); overload;
    procedure TestConnection(out ATableCount, AViewCount, AProcedureCount: Integer;
      out AServerInfo: string); overload;

    function Ask(const AQuestion: string;
      AStreamFinalAnswer: Boolean = True;
      const AOnChunk: TTokensTokenLLMStreamChunkProc = nil;
      const AOnStepLog: TTokensTokenFBAgentLogProc = nil;
      const AShouldCancel: TFunc<Boolean> = nil): TTokensTokenLLMResponse;

    property LLM: TTokensTokenLLMClient read FLLM;
    property EngineVersion: string read FEngineVersion;
    property EngineMajor: Integer read FEngineMajor;
    property EngineMinor: Integer read FEngineMinor;
    property DefaultCharset: string read FDefaultCharset;
    property ResolvedVendorLib: string read FResolvedVendorLib;
    property AllowedTables: TStringList read FAllowedTables;
    property EnforceSchemaInspection: Boolean read FEnforceSchemaInspection write FEnforceSchemaInspection;
    property MaxQueryRows: Integer read FMaxQueryRows write FMaxQueryRows;
    property MaxToolIterations: Integer read FMaxToolIterations write FMaxToolIterations;
    property MaxFieldTextLength: Integer read FMaxFieldTextLength write FMaxFieldTextLength;
    property ExtraBusinessRules: string read FExtraBusinessRules write FExtraBusinessRules;
    property OnDebugLog: TTokensTokenFBAgentDebugProc read FOnDebugLog write FOnDebugLog;
  end;

implementation

uses
  Winapi.Windows,
  System.Win.Registry,
  System.SyncObjs,
  System.Character,
  System.Diagnostics,
  System.StrUtils,
  System.Math,
  System.IOUtils,
  Data.FmtBcd,
  FireDAC.ConsoleUI.Wait;

const
  TOOL_CONSULTAR_ARTIGO        = 'consultar_artigo_erp';
  TOOL_BUSCAR_SCHEMA           = 'buscar_tabelas_ou_colunas';
  TOOL_ESTRUTURA_TABS          = 'obter_estrutura_tabelas';
  TOOL_EXECUTAR_SELECT         = 'executar_select_firebird';
  MAX_SESSION_CACHED_SCHEMAS   = 10;
  MAX_SESSION_ACTIVE_ARTICLES  = 3;
  MAX_SESSION_LAST_QUERIES     = 4;

var
  GFBDriverLock: TCriticalSection = nil;
  GFBDriverLink: TFDPhysFBDriverLink = nil;

procedure ConfigureSharedFBVendorLib(const AVendorLib: string);
begin
  if GFBDriverLock = nil then
    Exit;

  GFBDriverLock.Enter;
  try
    if GFBDriverLink = nil then
      GFBDriverLink := TFDPhysFBDriverLink.Create(nil);

    if (AVendorLib.Trim <> '') and (not SameText(GFBDriverLink.VendorLib, AVendorLib.Trim)) then
      GFBDriverLink.VendorLib := AVendorLib.Trim;
  finally
    GFBDriverLock.Leave;
  end;
end;

{ TTokensTokenFirebirdConfig }

class function TTokensTokenFirebirdConfig.CreateDefault(
  const ADatabasePath: string): TTokensTokenFirebirdConfig;
begin
  Result.Server := TOKENSTOKEN_FB_DEFAULT_SERVER;
  Result.Port := TOKENSTOKEN_FB_DEFAULT_PORT;
  Result.Database := ADatabasePath;
  Result.UserName := TOKENSTOKEN_FB_DEFAULT_USER;
  Result.Password := TOKENSTOKEN_FB_DEFAULT_PASS;
  Result.CharacterSet := TOKENSTOKEN_FB_DEFAULT_CHARSET;
  Result.VendorLib := '';
end;

{ TTokensTokenFirebirdAIAgent }

constructor TTokensTokenFirebirdAIAgent.Create(ALLMClient: TTokensTokenLLMClient;
  AOwnsLLMClient: Boolean);
begin
  inherited Create;
  if ALLMClient = nil then
    raise ETokensTokenFirebirdAIException.Create('TTokensTokenLLMClient não pode ser nil.');

  FLLM := ALLMClient;
  FOwnsLLM := AOwnsLLMClient;

  FCachedTableNames := TStringList.Create;
  FCachedTableNames.CaseSensitive := False;

  FCachedViewNames := TStringList.Create;
  FCachedViewNames.CaseSensitive := False;

  FCachedSelectableProcs := TStringList.Create;
  FCachedSelectableProcs.CaseSensitive := False;

  FCachedAllProcs := TStringList.Create;
  FCachedAllProcs.CaseSensitive := False;

  FSchemaLoaded := False;
  FEngineVersion := '';
  FEngineMajor := 0;
  FEngineMinor := 0;
  FDefaultCharset := '';
  FResolvedVendorLib := '';

  FInspectedTables := TStringList.Create;
  FInspectedTables.CaseSensitive := False;

  FCachedSessionSchemas := TList<TTokensTokenCachedTableSchema>.Create;

  FCachedArticleCodes := TStringList.Create;
  FCachedArticleCodes.CaseSensitive := False;

  FLastTurnQueries := TList<TTokensTokenExecutedQueryInfo>.Create;
  FCurrentTurnQueries := TList<TTokensTokenExecutedQueryInfo>.Create;

  FAllowedTables := TStringList.Create;
  FAllowedTables.CaseSensitive := False;

  FArticles := TList<TTokensTokenKnowledgeArticle>.Create;

  FEnforceSchemaInspection := True;

  FConnection := TFDConnection.Create(nil);
  FConnection.LoginPrompt := False;
  FConnection.ResourceOptions.SilentMode := True;
  FConnection.TxOptions.ReadOnly := True;
  FConnection.TxOptions.Isolation := xiReadCommitted;
  FConnection.TxOptions.AutoCommit := True;

  FReadOnlyTx := TFDTransaction.Create(nil);
  FReadOnlyTx.Connection := FConnection;
  FReadOnlyTx.Options.ReadOnly := True;
  FReadOnlyTx.Options.Isolation := xiReadCommitted;
  FConnection.Transaction := FReadOnlyTx;
  FConnection.UpdateTransaction := FReadOnlyTx;

  FMaxQueryRows := TOKENSTOKEN_FB_DEFAULT_MAX_QUERY_ROWS;
  FMaxToolIterations := TOKENSTOKEN_FB_DEFAULT_MAX_TOOL_ITERATIONS;
  FMaxFieldTextLength := TOKENSTOKEN_FB_DEFAULT_MAX_FIELD_TEXT_LEN;

  FConfig := TTokensTokenFirebirdConfig.CreateDefault;
  RegisterFirebirdTools;
end;

destructor TTokensTokenFirebirdAIAgent.Destroy;
begin
  Disconnect;
  FReadOnlyTx.Free;
  FConnection.Free;
  FArticles.Free;
  FAllowedTables.Free;
  FCurrentTurnQueries.Free;
  FLastTurnQueries.Free;
  FCachedArticleCodes.Free;
  FCachedSessionSchemas.Free;
  FInspectedTables.Free;
  FCachedAllProcs.Free;
  FCachedSelectableProcs.Free;
  FCachedViewNames.Free;
  FCachedTableNames.Free;
  if FOwnsLLM then
    FLLM.Free;
  inherited;
end;

class procedure TTokensTokenFirebirdAIAgent.ParseEngineVersion(const AVersionStr: string;
  out AMajor, AMinor: Integer);
var
  LParts: TArray<string>;
  LClean, LSeg: string;
  I: Integer;
begin
  AMajor := 2;
  AMinor := 5;
  LClean := AVersionStr.Trim;
  if LClean = '' then
    Exit;

  LParts := LClean.Split(['.', '-', ' ']);
  if Length(LParts) >= 1 then
  begin
    LSeg := '';
    for I := 1 to LParts[0].Length do
      if LParts[0][I].IsDigit then
        LSeg := LSeg + LParts[0][I];
    if LSeg <> '' then
    begin
      AMajor := StrToIntDef(LSeg, 2);
      AMinor := 0;
    end;
  end;

  if Length(LParts) >= 2 then
  begin
    LSeg := '';
    for I := 1 to LParts[1].Length do
      if LParts[1][I].IsDigit then
        LSeg := LSeg + LParts[1][I];
    if LSeg <> '' then
      AMinor := StrToIntDef(LSeg, 0);
  end;
end;

function TTokensTokenFirebirdAIAgent.GetEngineLabel: string;
begin
  if FEngineVersion.Trim <> '' then
    Result := 'Firebird ' + FEngineVersion.Trim
  else
    Result := 'Firebird';
end;

class function TTokensTokenFirebirdAIAgent.ResolveBestVendorLib(
  const ACustomVendorLib: string): string;
var
  LAppDir, LPath, LInstPath: string;
  LVersionedItems: TStringList;
  LFallbacks: TArray<string>;
  LReg: TRegistry;
  I, LSepPos: Integer;

  procedure CollectFromFirebirdRoot(const ARootDir: string; ACheckNative, ACheckWow64: Boolean;
    const APriorityTag: string);
  var
    LSubDirs: TArray<string>;
    LDir, LBaseName: string;
  begin
    if not TDirectory.Exists(ARootDir) then
      Exit;
    try
      LSubDirs := TDirectory.GetDirectories(ARootDir, 'Firebird_*');
      for LDir in LSubDirs do
      begin
        LBaseName := UpperCase(ExtractFileName(ExcludeTrailingPathDelimiter(LDir)));
        if ACheckNative then
        begin
          LVersionedItems.Add(LBaseName + '|' + APriorityTag + '1|' +
            IncludeTrailingPathDelimiter(LDir) + 'fbclient.dll');
          LVersionedItems.Add(LBaseName + '|' + APriorityTag + '2|' +
            IncludeTrailingPathDelimiter(LDir) + 'bin\fbclient.dll');
        end;
        if ACheckWow64 then
        begin
          LVersionedItems.Add(LBaseName + '|' + APriorityTag + '3|' +
            IncludeTrailingPathDelimiter(LDir) + 'WOW64\fbclient.dll');
        end;
      end;
    except
      // Ignora pastas sem permissão de leitura
    end;
  end;

begin
  if ACustomVendorLib.Trim <> '' then
    Exit(ACustomVendorLib.Trim);

  LAppDir := IncludeTrailingPathDelimiter(ExtractFilePath(ParamStr(0)));
  if TFile.Exists(LAppDir + 'fbclient.dll') then
    Exit(LAppDir + 'fbclient.dll');

  // Busca da versão mais recente (5.0 -> 4.0 -> 3.0 -> 2.5) para a mais antiga,
  // pois o fbclient.dll 5.0 conecta via TCP/IP em todas as versões (2.5 a 5.0),
  // enquanto o fbclient.dll 2.5 não suporta autenticação Srp/WireCrypt do FB 3.0+.
  LVersionedItems := TStringList.Create;
  try
    {$IFDEF WIN64}
    CollectFromFirebirdRoot('C:\Program Files\Firebird', True, False, 'A');
    {$ELSE}
    CollectFromFirebirdRoot('C:\Program Files (x86)\Firebird', True, False, 'B');
    CollectFromFirebirdRoot('C:\Program Files\Firebird', False, True, 'A');
    {$ENDIF}

    LVersionedItems.Sort;
    for I := LVersionedItems.Count - 1 downto 0 do
    begin
      LSepPos := LastDelimiter('|', LVersionedItems[I]);
      if LSepPos > 0 then
      begin
        LPath := Copy(LVersionedItems[I], LSepPos + 1, MaxInt);
        if TFile.Exists(LPath) then
          Exit(LPath);
      end;
    end;
  finally
    LVersionedItems.Free;
  end;

  // Fallback via Registro do Windows (instalações em diretórios customizados)
  try
    LReg := TRegistry.Create(KEY_READ);
    try
      LReg.RootKey := HKEY_LOCAL_MACHINE;
      if LReg.OpenKeyReadOnly('SOFTWARE\Firebird Project\Firebird Server\Instances') then
      begin
        LInstPath := IncludeTrailingPathDelimiter(LReg.ReadString('DefaultInstance').Trim);
        if LInstPath <> '\' then
        begin
          {$IFDEF WIN64}
          if TFile.Exists(LInstPath + 'fbclient.dll') then
            Exit(LInstPath + 'fbclient.dll');
          if TFile.Exists(LInstPath + 'bin\fbclient.dll') then
            Exit(LInstPath + 'bin\fbclient.dll');
          {$ELSE}
          if TFile.Exists(LInstPath + 'WOW64\fbclient.dll') then
            Exit(LInstPath + 'WOW64\fbclient.dll');
          if ContainsText(LInstPath, '(x86)') or (not TDirectory.Exists(LInstPath + 'WOW64')) then
          begin
            if TFile.Exists(LInstPath + 'fbclient.dll') then
              Exit(LInstPath + 'fbclient.dll');
            if TFile.Exists(LInstPath + 'bin\fbclient.dll') then
              Exit(LInstPath + 'bin\fbclient.dll');
          end;
          {$ENDIF}
        end;
      end;
    finally
      LReg.Free;
    end;
  except
  end;

  {$IFDEF WIN64}
  LFallbacks := TArray<string>.Create(
    'C:\Program Files\Firebird\Firebird_5_0\fbclient.dll',
    'C:\Program Files\Firebird\Firebird_4_0\fbclient.dll',
    'C:\Program Files\Firebird\Firebird_3_0\fbclient.dll',
    'C:\Program Files\Firebird\Firebird_2_5\bin\fbclient.dll',
    'C:\Windows\System32\fbclient.dll'
  );
  {$ELSE}
  LFallbacks := TArray<string>.Create(
    'C:\Program Files\Firebird\Firebird_5_0\WOW64\fbclient.dll',
    'C:\Program Files (x86)\Firebird\Firebird_5_0\fbclient.dll',
    'C:\Program Files\Firebird\Firebird_4_0\WOW64\fbclient.dll',
    'C:\Program Files (x86)\Firebird\Firebird_4_0\fbclient.dll',
    'C:\Program Files\Firebird\Firebird_3_0\WOW64\fbclient.dll',
    'C:\Program Files (x86)\Firebird\Firebird_3_0\fbclient.dll',
    'C:\Program Files (x86)\Firebird\Firebird_2_5\bin\fbclient.dll',
    'C:\Program Files\Firebird\Firebird_2_5\WOW64\fbclient.dll',
    'C:\Windows\SysWOW64\fbclient.dll'
  );
  {$ENDIF}

  for LPath in LFallbacks do
  begin
    if TFile.Exists(LPath) then
      Exit(LPath);
  end;

  Result := '';
end;

class procedure TTokensTokenFirebirdAIAgent.BuildConnectionParams(
  const AConfig: TTokensTokenFirebirdConfig; AParams: TStrings; out AVendorLib: string);
var
  LDbRaw, LServer, LDatabase, LHostPart: string;
  LColonPos, LSlashPos, LPort: Integer;
begin
  AVendorLib := ResolveBestVendorLib(AConfig.VendorLib);

  LDbRaw := AConfig.Database.Trim;
  LServer := AConfig.Server.Trim;
  LPort := AConfig.Port;
  if LPort <= 0 then
    LPort := TOKENSTOKEN_FB_DEFAULT_PORT;
  LDatabase := LDbRaw;

  // Suporta tanto "F:\Pasta\TokensToken.FDB" quanto "localhost:F:\Pasta\TokensToken.FDB" ou "192.168.0.1/3050:D:\TokensToken.FDB"
  LColonPos := Pos(':', LDbRaw);
  if LColonPos > 2 then
  begin
    LHostPart := Copy(LDbRaw, 1, LColonPos - 1);
    LDatabase := Copy(LDbRaw, LColonPos + 1, MaxInt);
    LSlashPos := Pos('/', LHostPart);
    if LSlashPos > 0 then
    begin
      LServer := Copy(LHostPart, 1, LSlashPos - 1);
      LPort := StrToIntDef(Copy(LHostPart, LSlashPos + 1, MaxInt), LPort);
    end
    else
      LServer := LHostPart;
  end;

  AParams.Clear;
  AParams.Values['DriverID'] := 'FB';
  if LServer <> '' then
  begin
    AParams.Values['Protocol'] := 'TCPIP';
    AParams.Values['Server'] := LServer;
    AParams.Values['Port'] := IntToStr(LPort);
  end;
  AParams.Values['Database'] := LDatabase;
  AParams.Values['User_Name'] := AConfig.UserName.Trim;
  AParams.Values['Password'] := AConfig.Password;
  if AConfig.CharacterSet.Trim <> '' then
    AParams.Values['CharacterSet'] := AConfig.CharacterSet.Trim
  else
    AParams.Values['CharacterSet'] := TOKENSTOKEN_FB_DEFAULT_CHARSET;
end;

class function TTokensTokenFirebirdAIAgent.TryProbeServerVersion(
  const AConfig: TTokensTokenFirebirdConfig; out AEngineVersion, ADefaultCharset: string): Boolean;
var
  LConn: TFDConnection;
  LTx: TFDTransaction;
  LQry: TFDQuery;
  LVendor: string;
begin
  Result := False;
  AEngineVersion := '';
  ADefaultCharset := '';
  if AConfig.Database.Trim = '' then
    Exit;

  LConn := TFDConnection.Create(nil);
  LTx := TFDTransaction.Create(nil);
  LQry := TFDQuery.Create(nil);
  try
    try
      BuildConnectionParams(AConfig, LConn.Params, LVendor);
      ConfigureSharedFBVendorLib(LVendor);
      LConn.DriverName := 'FB';
      LConn.LoginPrompt := False;
      LConn.ResourceOptions.SilentMode := True;
      LConn.TxOptions.ReadOnly := True;
      LConn.TxOptions.Isolation := xiReadCommitted;
      LConn.TxOptions.AutoCommit := True;

      LTx.Connection := LConn;
      LTx.Options.ReadOnly := True;
      LTx.Options.Isolation := xiReadCommitted;
      LConn.Transaction := LTx;
      LConn.UpdateTransaction := LTx;

      LConn.Connected := True;
      LQry.Connection := LConn;
      LQry.SQL.Text :=
        'SELECT TRIM(COALESCE(RDB$GET_CONTEXT(''SYSTEM'', ''ENGINE_VERSION''), '''')) AS VERSAO, ' +
        '       TRIM(COALESCE(RDB$CHARACTER_SET_NAME, '''')) AS CHARSET_PADRAO ' +
        'FROM RDB$DATABASE';
      LQry.Open;
      if not LQry.Eof then
      begin
        AEngineVersion := LQry.FieldByName('VERSAO').AsString.Trim;
        ADefaultCharset := LQry.FieldByName('CHARSET_PADRAO').AsString.Trim;
        Result := AEngineVersion <> '';
      end;
    except
      Result := False;
    end;
  finally
    LQry.Free;
    if LConn.Connected then
      LConn.Connected := False;
    LTx.Free;
    LConn.Free;
  end;
end;

procedure TTokensTokenFirebirdAIAgent.ClearSchemaCacheLists;
begin
  FCachedTableNames.Clear;
  FCachedViewNames.Clear;
  FCachedSelectableProcs.Clear;
  FCachedAllProcs.Clear;
  FSchemaLoaded := False;
  FEngineVersion := '';
  FEngineMajor := 0;
  FEngineMinor := 0;
  FDefaultCharset := '';
end;

procedure TTokensTokenFirebirdAIAgent.ConfigureDatabase(const AConfig: TTokensTokenFirebirdConfig);
begin
  Disconnect;
  FConfig := AConfig;
  ClearSchemaCacheLists;
  ClearSessionContextMemory;
  ApplyConnectionConfig;
end;

procedure TTokensTokenFirebirdAIAgent.ConfigureFromConnection(ASourceConnection: TFDConnection);
begin
  if ASourceConnection = nil then
    raise ETokensTokenFirebirdAIException.Create('ASourceConnection não pode ser nil.');

  Disconnect;
  ClearSchemaCacheLists;
  ClearSessionContextMemory;
  FConnection.Params.Assign(ASourceConnection.Params);
  FConnection.LoginPrompt := False;
  FConnection.ResourceOptions.SilentMode := True;
  FConnection.TxOptions.ReadOnly := True;
  FReadOnlyTx.Options.ReadOnly := True;
end;

procedure TTokensTokenFirebirdAIAgent.ApplyConnectionConfig;
var
  LVendor: string;
begin
  BuildConnectionParams(FConfig, FConnection.Params, LVendor);
  FConnection.DriverName := 'FB';
  FResolvedVendorLib := LVendor;
  ConfigureSharedFBVendorLib(LVendor);
end;

procedure TTokensTokenFirebirdAIAgent.Disconnect;
begin
  if FConnection.Connected then
    FConnection.Connected := False;
end;

procedure TTokensTokenFirebirdAIAgent.EnsureConnected;
var
  LErrLower, LVendorInfo: string;
begin
  if not FConnection.Connected then
  begin
    if FConnection.Params.Values['Database'].Trim = '' then
      ApplyConnectionConfig;
    if FConnection.Params.Values['Database'].Trim = '' then
      raise ETokensTokenFirebirdAIException.Create('Caminho do banco Firebird (.FDB) não informado.');
    try
      FConnection.Connected := True;
    except
      on E: Exception do
      begin
        LErrLower := E.Message.ToLower;
        if ContainsText(LErrLower, 'wirecrypt') or
           ContainsText(LErrLower, 'srp') or
           ContainsText(LErrLower, 'matching authentication') or
           ContainsText(LErrLower, 'crypt') then
        begin
          if FResolvedVendorLib <> '' then
            LVendorInfo := FResolvedVendorLib
          else
            LVendorInfo := '(fbclient.dll padrão do sistema)';
          raise ETokensTokenFirebirdAIException.CreateFmt(
            '%s' + sLineBreak +
            '[Dica Firebird 3.0 a 5.0]: A biblioteca cliente carregada (%s) aparenta ser de uma versão antiga (ex.: 2.5) ' +
            'incompatível com a criptografia/autenticação Srp do servidor. Coloque o fbclient.dll do Firebird 5.0 (%s) na pasta do executável.',
            [E.Message, LVendorInfo, {$IFDEF WIN64}'64-bits'{$ELSE}'32-bits / WOW64'{$ENDIF}]);
        end;
        raise;
      end;
    end;
  end;
end;

function TTokensTokenFirebirdAIAgent.IsTableAllowed(const ATableName: string): Boolean;
begin
  if FAllowedTables.Count = 0 then
    Result := True
  else
    Result := FAllowedTables.IndexOf(ATableName.Trim) >= 0;
end;

function TTokensTokenFirebirdAIAgent.IsKnownSchemaObject(const AName: string): Boolean;
begin
  Result := (FCachedTableNames.IndexOf(AName) >= 0) or
            (FCachedViewNames.IndexOf(AName) >= 0) or
            (FCachedAllProcs.IndexOf(AName) >= 0);
end;

procedure TTokensTokenFirebirdAIAgent.RefreshSchemaCache;
begin
  ClearSchemaCacheLists;
  ClearSessionContextMemory;
  EnsureConnected;
  LoadTableCacheIfNeeded;
end;

procedure TTokensTokenFirebirdAIAgent.LoadTableCacheIfNeeded;
var
  LQry: TFDQuery;
  LObjName, LPkgFilter: string;
begin
  if FSchemaLoaded then
    Exit;

  EnsureConnected;
  ClearSchemaCacheLists;

  LQry := TFDQuery.Create(nil);
  try
    LQry.Connection := FConnection;

    // 0. Versão real do servidor Firebird (funciona do Firebird 2.1 até 5.0+)
    LQry.SQL.Text :=
      'SELECT TRIM(COALESCE(RDB$GET_CONTEXT(''SYSTEM'', ''ENGINE_VERSION''), '''')) AS VERSAO, ' +
      '       TRIM(COALESCE(RDB$CHARACTER_SET_NAME, '''')) AS CHARSET_PADRAO ' +
      'FROM RDB$DATABASE';
    LQry.Open;
    if not LQry.Eof then
    begin
      FEngineVersion := LQry.FieldByName('VERSAO').AsString.Trim;
      FDefaultCharset := LQry.FieldByName('CHARSET_PADRAO').AsString.Trim;
    end;
    ParseEngineVersion(FEngineVersion, FEngineMajor, FEngineMinor);

    // 1. Tabelas e Views de usuário
    LQry.Close;
    LQry.SQL.Text :=
      'SELECT TRIM(RDB$RELATION_NAME) AS NOME, ' +
      '       CASE WHEN RDB$VIEW_BLR IS NOT NULL THEN 1 ELSE 0 END AS IS_VIEW ' +
      'FROM RDB$RELATIONS ' +
      'WHERE COALESCE(RDB$SYSTEM_FLAG, 0) = 0 ' +
      'ORDER BY 1';
    LQry.Open;
    while not LQry.Eof do
    begin
      LObjName := LQry.FieldByName('NOME').AsString.Trim;
      if (LObjName <> '') and IsTableAllowed(LObjName) then
      begin
        if LQry.FieldByName('IS_VIEW').AsInteger = 1 then
          FCachedViewNames.Add(LObjName)
        else
          FCachedTableNames.Add(LObjName);
      end;
      LQry.Next;
    end;

    // 2. Stored Procedures globais de usuário (no FB 3.0+ ignora procedures internas de PACKAGE)
    if FEngineMajor >= 3 then
      LPkgFilter := 'AND RDB$PACKAGE_NAME IS NULL '
    else
      LPkgFilter := '';

    LQry.Close;
    LQry.SQL.Text :=
      'SELECT TRIM(RDB$PROCEDURE_NAME) AS NOME, ' +
      '       COALESCE(RDB$PROCEDURE_OUTPUTS, 0) AS OUTPUTS ' +
      'FROM RDB$PROCEDURES ' +
      'WHERE COALESCE(RDB$SYSTEM_FLAG, 0) = 0 ' +
      LPkgFilter +
      'ORDER BY 1';
    LQry.Open;
    while not LQry.Eof do
    begin
      LObjName := LQry.FieldByName('NOME').AsString.Trim;
      if (LObjName <> '') and IsTableAllowed(LObjName) then
      begin
        FCachedAllProcs.Add(LObjName);
        if LQry.FieldByName('OUTPUTS').AsInteger > 0 then
          FCachedSelectableProcs.Add(LObjName);
      end;
      LQry.Next;
    end;

    FSchemaLoaded := True;
    RegisterFirebirdTools;
  finally
    LQry.Free;
  end;
end;

procedure TTokensTokenFirebirdAIAgent.TestConnection(out ATableCount: Integer;
  out AServerInfo: string);
var
  LViews, LProcs: Integer;
begin
  TestConnection(ATableCount, LViews, LProcs, AServerInfo);
end;

procedure TTokensTokenFirebirdAIAgent.TestConnection(out ATableCount, AViewCount,
  AProcedureCount: Integer; out AServerInfo: string);
begin
  EnsureConnected;
  ClearSchemaCacheLists;
  LoadTableCacheIfNeeded;
  ATableCount := FCachedTableNames.Count;
  AViewCount := FCachedViewNames.Count;
  AProcedureCount := FCachedAllProcs.Count;
  AServerInfo := Format('Firebird %s (Charset: %s)',
    [IfThen(FEngineVersion <> '', FEngineVersion, '?'),
     IfThen(FDefaultCharset <> '', FDefaultCharset, 'NONE')]);
end;

procedure TTokensTokenFirebirdAIAgent.ClearSessionContextMemory;
begin
  FInspectedTables.Clear;
  FCachedSessionSchemas.Clear;
  FCachedArticleCodes.Clear;
  FLastTurnQueries.Clear;
  FCurrentTurnQueries.Clear;
end;

procedure TTokensTokenFirebirdAIAgent.SyncInspectedTablesFromSessionSchemas;
var
  I: Integer;
  LName: string;
begin
  FInspectedTables.Clear;
  for I := 0 to FCachedSessionSchemas.Count - 1 do
  begin
    LName := FCachedSessionSchemas[I].ObjectName.Trim.ToUpper;
    if (LName <> '') and (FCachedSessionSchemas[I].CompactSignature.Trim <> '') and
       (FInspectedTables.IndexOf(LName) < 0) then
      FInspectedTables.Add(LName);
  end;
end;

procedure TTokensTokenFirebirdAIAgent.UpsertSessionCachedSchema(
  const AObjectName, AObjectKind, ACompactSignature: string);
var
  LCleanName, LCleanSig: string;
  LRec: TTokensTokenCachedTableSchema;
  I: Integer;
begin
  LCleanName := AObjectName.Trim.ToUpper;
  LCleanSig := ACompactSignature.Trim;
  if (LCleanName = '') or (LCleanSig = '') then
    Exit;

  for I := FCachedSessionSchemas.Count - 1 downto 0 do
  begin
    if SameText(FCachedSessionSchemas[I].ObjectName, LCleanName) then
      FCachedSessionSchemas.Delete(I);
  end;

  while FCachedSessionSchemas.Count >= MAX_SESSION_CACHED_SCHEMAS do
    FCachedSessionSchemas.Delete(0);

  LRec.ObjectName := LCleanName;
  LRec.ObjectKind := AObjectKind.Trim.ToUpper;
  LRec.CompactSignature := LCleanSig;
  FCachedSessionSchemas.Add(LRec);

  SyncInspectedTablesFromSessionSchemas;
end;

procedure TTokensTokenFirebirdAIAgent.TouchSessionArticleCode(const ACode: string);
var
  LClean: string;
  LIdx: Integer;
begin
  LClean := ACode.Trim.ToUpper;
  if LClean = '' then
    Exit;

  LIdx := FCachedArticleCodes.IndexOf(LClean);
  if LIdx >= 0 then
    FCachedArticleCodes.Delete(LIdx);

  while FCachedArticleCodes.Count >= MAX_SESSION_ACTIVE_ARTICLES do
    FCachedArticleCodes.Delete(0);

  FCachedArticleCodes.Add(LClean);
end;

procedure TTokensTokenFirebirdAIAgent.ClearConversation;
begin
  FLLM.ClearHistory;
  ClearSessionContextMemory;
end;

function TTokensTokenFirebirdAIAgent.GetInspectedTables: TArray<string>;
begin
  Result := FInspectedTables.ToStringArray;
end;

procedure TTokensTokenFirebirdAIAgent.SetInspectedTables(const ATables: TArray<string>);
var
  LTbl: string;
begin
  FInspectedTables.Clear;
  for LTbl in ATables do
  begin
    if (LTbl.Trim <> '') and (FInspectedTables.IndexOf(LTbl.Trim) < 0) then
      FInspectedTables.Add(LTbl.Trim.ToUpper);
  end;
end;

function TTokensTokenFirebirdAIAgent.ExportSessionState: TTokensTokenAgentSessionState;
begin
  Result.ConversationSummary := FLLM.ConversationSummary;
  Result.CachedSchemas := FCachedSessionSchemas.ToArray;
  Result.ActiveArticleCodes := FCachedArticleCodes.ToStringArray;
  Result.LastQueries := FLastTurnQueries.ToArray;
end;

procedure TTokensTokenFirebirdAIAgent.ImportSessionState(
  const AState: TTokensTokenAgentSessionState);
var
  LSchema: TTokensTokenCachedTableSchema;
  LCode: string;
  LQryInfo: TTokensTokenExecutedQueryInfo;
begin
  ClearSessionContextMemory;
  FLLM.ConversationSummary := AState.ConversationSummary.Trim;

  for LSchema in AState.CachedSchemas do
  begin
    if (LSchema.ObjectName.Trim <> '') and (LSchema.CompactSignature.Trim <> '') then
      UpsertSessionCachedSchema(LSchema.ObjectName, LSchema.ObjectKind, LSchema.CompactSignature);
  end;

  for LCode in AState.ActiveArticleCodes do
  begin
    if LCode.Trim <> '' then
      TouchSessionArticleCode(LCode);
  end;

  for LQryInfo in AState.LastQueries do
  begin
    if (LQryInfo.SQL.Trim <> '') and (FLastTurnQueries.Count < MAX_SESSION_LAST_QUERIES) then
      FLastTurnQueries.Add(LQryInfo);
  end;
end;

procedure TTokensTokenFirebirdAIAgent.SetArticles(const AArticles: TArray<TTokensTokenKnowledgeArticle>);
var
  LItem, LNorm: TTokensTokenKnowledgeArticle;
begin
  FArticles.Clear;
  for LItem in AArticles do
  begin
    LNorm.Code := LItem.Code.Trim.ToUpper;
    LNorm.Title := LItem.Title.Trim;
    LNorm.Summary := LItem.Summary.Trim;
    LNorm.LinkedTables := LItem.LinkedTables.Trim.ToUpper;
    LNorm.Content := LItem.Content.Trim;
    if (LNorm.Code <> '') and (LNorm.Content <> '') then
      FArticles.Add(LNorm);
  end;
  RegisterFirebirdTools;
end;

function TTokensTokenFirebirdAIAgent.GetArticles: TArray<TTokensTokenKnowledgeArticle>;
begin
  Result := FArticles.ToArray;
end;

procedure TTokensTokenFirebirdAIAgent.ClearArticles;
begin
  FArticles.Clear;
  RegisterFirebirdTools;
end;

procedure TTokensTokenFirebirdAIAgent.RegisterFirebirdTools;
var
  LVerLabel, LSqlParamHint: string;
begin
  FLLM.ClearTools;
  LVerLabel := GetEngineLabel;

  if FEngineMajor >= 3 then
    LSqlParamHint := Format(
      'Consulta SELECT 100%% compatível com %s Dialect 3 (use SELECT FIRST N [SKIP M] ou OFFSET M ROWS FETCH FIRST N ROWS ONLY, ' +
      'CONTAINING, EXTRACT, DATEADD, COALESCE, LIST e Window Functions OVER/ROW_NUMBER/DENSE_RANK quando útil; ' +
      'NUNCA use LIMIT, TOP, ILIKE, IFNULL ou STRING_AGG).',
      [LVerLabel])
  else
    LSqlParamHint := Format(
      'Consulta SELECT 100%% compatível com %s Dialect 3 (use SELECT FIRST N [SKIP M], CONTAINING, EXTRACT, DATEADD, COALESCE, LIST; ' +
      'NUNCA use LIMIT, TOP, ILIKE, ROW_NUMBER ou OVER).',
      [LVerLabel]);

  if FArticles.Count > 0 then
  begin
    FLLM.RegisterTool(
      TOOL_CONSULTAR_ARTIGO,
      'ETAPA 0 (CONSULTA DE REGRAS DA EMPRESA SOB DEMANDA): Lê o conteúdo completo de um ou mais artigos da Base de Conhecimento do ERP desta empresa (contendo tabelas oficiais do módulo, relacionamentos JOIN, significados de séries/status e estrutura automática das tabelas vinculadas). SEMPRE chame esta ferramenta PRIMEIRO quando o tema da pergunta corresponder a algum artigo listado no catálogo!',
      '{' +
        '"type":"object",' +
        '"properties":{' +
          '"codigos":{' +
            '"type":"array",' +
            '"items":{"type":"string"},' +
            '"description":"Lista com os códigos dos artigos desejados conforme o catálogo (ex: [\"VENDAS\"] ou [\"VENDAS\", \"FINANCEIRO\"])."'+
          '}' +
        '},' +
        '"required":["codigos"]' +
      '}'
    );
  end;

  FLLM.RegisterTool(
    TOOL_BUSCAR_SCHEMA,
    'ETAPA 1 (Descoberta): Busca nomes de tabelas, views, stored procedures ou colunas no dicionário do banco ' + LVerLabel + ' que contenham um termo.',
    '{' +
      '"type":"object",' +
      '"properties":{' +
        '"termo":{"type":"string","description":"Parte do nome da tabela, view, procedure ou coluna (ex: VENDA, CLIE, PROD, CARDEX, CAIXA, COMIS, SALDO). Deixe vazio para listar todos."}' +
      '},' +
      '"required":[]' +
    '}'
  );

  FLLM.RegisterTool(
    TOOL_ESTRUTURA_TABS,
    'ETAPA 2 (OBRIGATÓRIA ANTES DE QUALQUER SQL): Lê do ' + LVerLabel + ' a estrutura real de uma ou mais TABELAS, VIEWS ou STORED PROCEDURES (retorna colunas, parâmetros de entrada/saída, chave primária e o código-fonte SQL de Views e Procedures com as regras de negócio do ERP). É PROIBIDO chamar executar_select_firebird sem antes inspecionar os objetos envolvidos com esta ferramenta.',
    '{' +
      '"type":"object",' +
      '"properties":{' +
        '"tabelas":{' +
          '"type":"array",' +
          '"items":{"type":"string"},' +
          '"description":"Lista com os nomes exatos das tabelas, views ou procedures a inspecionar (ex: [\"RESUMO_VENDA\", \"RELVENDA\", \"ACADCLIE\"])."'+
        '}' +
      '},' +
      '"required":["tabelas"]' +
    '}'
  );

  FLLM.RegisterTool(
    TOOL_EXECUTAR_SELECT,
    'ETAPA 3 (Consulta): Executa uma consulta SQL somente leitura (SELECT) estritamente compatível com ' + LVerLabel + ' (SQL Dialect 3). Só pode ser chamada APÓS ler a estrutura das tabelas via obter_estrutura_tabelas.',
    '{' +
      '"type":"object",' +
      '"properties":{' +
        '"sql":{"type":"string","description":"' + LSqlParamHint + '"},' +
        '"motivo":{"type":"string","description":"Breve descrição em português do objetivo desta consulta."}' +
      '},' +
      '"required":["sql"]' +
    '}'
  );
end;

function TTokensTokenFirebirdAIAgent.BuildSystemPrompt: string;
var
  LSB: TStringBuilder;
  I, J, LEffMajor: Integer;
  LVerLabel, LVerUpper: string;
  LHasActiveArticles: Boolean;
  LQryMem: TTokensTokenExecutedQueryInfo;
begin
  LoadTableCacheIfNeeded;
  LVerLabel := GetEngineLabel;
  if LVerLabel = 'Firebird' then
    LVerLabel := 'Firebird 2.5';
  LVerUpper := LVerLabel.ToUpper;
  LEffMajor := IfThen(FEngineMajor > 0, FEngineMajor, 2);

  LSB := TStringBuilder.Create;
  try
    LSB.AppendLine('Você é um especialista sênior em sistemas ERP Delphi e banco de dados **' + LVerLabel + ' (SQL Dialect 3)**.');
    LSB.AppendLine('Sua missão é responder às perguntas do usuário consultando dados reais no banco ' + LVerLabel + ' conectado.');
    LSB.AppendLine('Responda sempre em português de forma clara, precisa e bem estruturada.');
    LSB.AppendLine;
    LSB.AppendLine('====================================================================');
    LSB.AppendLine(TTokensTokenLLMClient.BuildCurrentDateContextBlock);
    LSB.AppendLine('====================================================================');
    LSB.AppendLine;
    LSB.AppendLine('====================================================================');
    LSB.AppendLine('FLUXO DE TRABALHO OBRIGATÓRIO (NUNCA PULE ETAPAS!)');
    LSB.AppendLine('====================================================================');
    LSB.AppendLine('ETAPA 1 - ENTENDER AS REGRAS DA EMPRESA E O BANCO:');
    if FArticles.Count > 0 then
      LSB.AppendLine('  - PRIORIDADE 1: Verifique o ÍNDICE DA BASE DE CONHECIMENTO DA EMPRESA abaixo. Se houver artigo relacionado ao tema e ele AINDA NÃO estiver carregado em "CONTEXTO TÉCNICO JÁ CARREGADO NESTA SESSÃO", chame PRIMEIRO "' + TOOL_CONSULTAR_ARTIGO + '" para carregar as regras e tabelas daquele módulo!')
    else
      LSB.AppendLine('  - Analise as listas de TABELAS, VIEWS e STORED PROCEDURES ao final deste prompt.');
    LSB.AppendLine('  - Caso não haja artigo específico para o tema na Base de Conhecimento, priorize Views e Stored Procedures relacionadas ao assunto na ETAPA 2 para aproveitar consultas prontas ou entender pelas regras SQL delas quais tabelas/status o sistema utiliza.');
    LSB.AppendLine('  - Use "' + TOOL_BUSCAR_SCHEMA + '" apenas quando precisar localizar em qual objeto está uma coluna ou termo específico.');
    LSB.AppendLine('ETAPA 2 - LER A ESTRUTURA REAL DE TABELAS, VIEWS E PROCEDURES (OBRIGATÓRIO PARA OBJETOS AINDA NÃO CARREGADOS NA SESSÃO!):');
    LSB.AppendLine('  - ANTES de executar SQL em qualquer objeto que AINDA NÃO conste na seção "CONTEXTO TÉCNICO JÁ CARREGADO NESTA SESSÃO", você DEVE OBRIGATORIAMENTE chamar "' + TOOL_ESTRUTURA_TABS + '" passando esses objetos.');
    LSB.AppendLine('  - ATALHO DE SESSÃO: Para objetos e artigos que JÁ aparecem em "CONTEXTO TÉCNICO JÁ CARREGADO NESTA SESSÃO", NÃO chame "' + TOOL_ESTRUTURA_TABS + '" nem "' + TOOL_CONSULTAR_ARTIGO + '" novamente — vá direto para "' + TOOL_EXECUTAR_SELECT + '" na Iteração #1!');
    LSB.AppendLine('  - Para Views e Procedures, "' + TOOL_ESTRUTURA_TABS + '" retorna os parâmetros de entrada na ordem exata, as colunas de saída e o código-fonte SQL interno ("fonte_sql"). Se a procedure usar tabelas internas que você também queira consultar diretamente, chame "' + TOOL_ESTRUTURA_TABS + '" para essas tabelas antes de consultá-las.');
    LSB.AppendLine('  - NUNCA adivinhe nomes de colunas ou parâmetros.');
    LSB.AppendLine('ETAPA 3 - EXECUTAR CONSULTA SQL NO ' + LVerUpper + ':');
    LSB.AppendLine('  - Somente APÓS conhecer a estrutura exata dos objetos, chame "' + TOOL_EXECUTAR_SELECT + '" usando exclusivamente sintaxe válida do **' + LVerLabel + '**.');
    LSB.AppendLine('  - Para consultar uma Stored Procedure selecionável no Firebird, use diretamente no FROM: "SELECT * FROM NOME_PROCEDURE(''param1'', ''param2'', ...)" respeitando a ordem exata de "parametros_entrada" (se exigir código de empresa como CEMP e não souber qual é, verifique antes os códigos de empresa existentes).');
    LSB.AppendLine;
    LSB.AppendLine('====================================================================');
    LSB.AppendLine('OTIMIZAÇÃO DE VELOCIDADE E CHAMADAS EM PARALELO (BATCHING OBRIGATÓRIO)');
    LSB.AppendLine('====================================================================');
    LSB.AppendLine('Cada ida e volta custa vários segundos. Minimize o número de iterações:');
    LSB.AppendLine('1. PARALLEL TOOL CALLS (AGRUPAR NA MESMA ITERAÇÃO):');
    LSB.AppendLine('   - Sempre que precisar de mais de uma ferramenta independente, envie TODAS JUNTAS na mesma resposta!');
    LSB.AppendLine('   - Exemplo: se na Iteração #1 você vai chamar "' + TOOL_CONSULTAR_ARTIGO + '" E já vê na lista de objetos do banco tabelas auxiliares que vai usar no JOIN (ex.: ACADVEND, ACADCLIE, PARAMETR), chame "' + TOOL_CONSULTAR_ARTIGO + '" E "' + TOOL_ESTRUTURA_TABS + '" JUNTOS na Iteração #1!');
    LSB.AppendLine('   - Ao chamar "' + TOOL_ESTRUTURA_TABS + '", passe TODOS os objetos necessários em uma única chamada no array "tabelas" (nunca um por iteração).');
    LSB.AppendLine('2. NÃO CHAME "' + TOOL_BUSCAR_SCHEMA + '" DESNECESSARIAMENTE:');
    LSB.AppendLine('   - Se o nome da tabela, view ou procedure já está visível nas listas deste prompt ou no artigo, PULE "' + TOOL_BUSCAR_SCHEMA + '" e chame "' + TOOL_ESTRUTURA_TABS + '" diretamente.');
    LSB.AppendLine('3. EVITE RE-CONSULTAS SQL REDUNDANTES:');
    LSB.AppendLine('   - Monte o primeiro SELECT já completo com todas as métricas necessárias (COUNT, SUM, ticket médio, datas).');
    LSB.AppendLine('   - Se precisar de duas consultas independentes (ex.: vendas + financeiro, ou resumo + ranking), envie os dois "' + TOOL_EXECUTAR_SELECT + '" em paralelo na mesma iteração.');
    LSB.AppendLine('   - Cálculos matemáticos simples sobre os dados já retornados (percentuais, médias, variações) devem ser feitos diretamente por você na resposta final, sem gastar nova query no banco.');
    LSB.AppendLine;
    LSB.AppendLine('====================================================================');
    LSB.AppendLine('REGRAS ESTRITAS DE SQL PARA ' + LVerUpper + ' (SQL DIALECT 3)');
    LSB.AppendLine('====================================================================');
    if LEffMajor <= 2 then
    begin
      LSB.AppendLine('O banco conectado é **' + LVerLabel + '** (NÃO é PostgreSQL, NÃO é MySQL, NÃO é SQL Server e NÃO é Firebird 3.0+):');
      LSB.AppendLine('1. PAGINAÇÃO / LIMITE DE LINHAS:');
      LSB.AppendLine('   - CORRETO: "SELECT FIRST 10 CODIGO, NOME FROM ..." ou "SELECT FIRST 10 SKIP 20 ...".');
      LSB.AppendLine('   - Com DISTINCT, o FIRST vem ANTES do DISTINCT: "SELECT FIRST 10 DISTINCT ...".');
      LSB.AppendLine('   - PROIBIDO (erro de sintaxe no Firebird 2.5): LIMIT, OFFSET, TOP, FETCH FIRST.');
      LSB.AppendLine('2. SEM WINDOW FUNCTIONS NO FIREBIRD 2.5:');
      LSB.AppendLine('   - PROIBIDO: OVER (...), PARTITION BY, ROW_NUMBER(), RANK(), DENSE_RANK(), LAG(), LEAD() NÃO existem no Firebird 2.5.');
      LSB.AppendLine('   - Use GROUP BY, ORDER BY com SELECT FIRST N ou subconsultas correlacionadas.');
    end
    else
    begin
      LSB.AppendLine('O banco conectado é **' + LVerLabel + '** (NÃO é PostgreSQL, NÃO é MySQL e NÃO é SQL Server):');
      LSB.AppendLine('1. PAGINAÇÃO / LIMITE DE LINHAS:');
      LSB.AppendLine('   - CORRETO: "SELECT FIRST 10 CODIGO, NOME FROM ..." (com DISTINCT: "SELECT FIRST 10 DISTINCT ...") OU padrão ANSI do Firebird 3.0+: "OFFSET 20 ROWS FETCH FIRST 10 ROWS ONLY" ao final da query.');
      LSB.AppendLine('   - PROIBIDO (não existem em nenhuma versão do Firebird): LIMIT, TOP.');
      LSB.AppendLine('2. WINDOW FUNCTIONS E RECURSOS ANALÍTICOS DISPONÍVEIS (' + LVerLabel + '):');
      LSB.AppendLine('   - PERMITIDO: OVER (PARTITION BY ... ORDER BY ...), ROW_NUMBER(), RANK(), DENSE_RANK(), LAG(), LEAD(), SUM(...) OVER (...) e CTEs (WITH ... AS).');
      if LEffMajor >= 4 then
        LSB.AppendLine('   - Suporte nativo do Firebird 4.0+/5.0+ ativo (cláusula WINDOW, tipos INT128/DECFLOAT, TIME/TIMESTAMP WITH TIME ZONE' +
          IfThen(LEffMajor >= 5, ', LATERAL joins e otimizações do Firebird 5.0', '') + ').');
    end;
    LSB.AppendLine('3. STRINGS E BUSCA TEXTUAL:');
    LSB.AppendLine('   - Busca case-insensitive nativa: prefira "campo CONTAINING ''texto''" (ignora maiúsculas/minúsculas nativamente no Firebird).');
    LSB.AppendLine('   - Concatenação: use "||" (NUNCA use CONCAT()). Atenção: se um operando puder ser NULL, envolva com COALESCE(campo, '''').');
    LSB.AppendLine('   - Substring: "SUBSTRING(campo FROM 1 FOR 10)" (NUNCA use SUBSTR(campo, 1, 10) com vírgulas).');
    LSB.AppendLine('   - Tamanho de string: "CHAR_LENGTH(TRIM(campo))" (NUNCA use LEN() ou LENGTH()).');
    LSB.AppendLine('   - Agregar textos por grupo: "LIST(TRIM(campo), '', '')" (NUNCA use STRING_AGG ou GROUP_CONCAT).');
    LSB.AppendLine('   - Campos CHAR possuem espaços à direita; use TRIM(campo) ao exibir ou comparar quando necessário.');
    LSB.AppendLine('   - PROIBIDO: ILIKE, CONCAT(), LEN(), SUBSTR(), STRING_AGG(), GROUP_CONCAT().');
    LSB.AppendLine('4. DATAS E HORAS:');
    LSB.AppendLine('   - CORRETO: CURRENT_DATE, CURRENT_TIMESTAMP, EXTRACT(YEAR FROM campo), EXTRACT(MONTH FROM campo), EXTRACT(DAY FROM campo).');
    LSB.AppendLine('   - Aritmética de datas: DATEADD(-30 DAY TO CURRENT_DATE), DATEADD(1 MONTH TO campo), DATEDIFF(DAY FROM data_inicial TO data_final).');
    LSB.AppendLine('   - Literais de data: CAST(''2026-01-01'' AS DATE) ou ''2026-01-01''.');
    LSB.AppendLine('   - PROIBIDO: NOW(), GETDATE(), CURDATE(), YEAR(campo), MONTH(campo), DATE_SUB(), DATE_TRUNC(), INTERVAL.');
    LSB.AppendLine('5. TIPOS BOOLEANOS E CONDICIONAIS:');
    if LEffMajor <= 2 then
      LSB.AppendLine('   - Firebird 2.5 NÃO possui tipo BOOLEAN nativo (flags costumam usar ''S''/''N'', ''T''/''F'' ou 1/0).')
    else
      LSB.AppendLine('   - ' + LVerLabel + ' suporta BOOLEAN nativo (TRUE/FALSE), mas tabelas de ERP frequentemente usam CHAR(1) (''S''/''N'', ''T''/''F'') ou SMALLINT (1/0) — confira sempre o tipo exato retornado em "' + TOOL_ESTRUTURA_TABS + '".');
    LSB.AppendLine('   - Condicionais e nulos: use COALESCE(a, b), NULLIF(a, b), IIF(condicao, v_true, v_false) ou CASE WHEN ... THEN ... ELSE ... END.');
    LSB.AppendLine('   - PROIBIDO: IFNULL(), ISNULL(), NVL().');
    LSB.AppendLine('6. PERFORMANCE E SEGURANÇA:');
    LSB.AppendLine('   - Somente consultas SELECT são permitidas.');
    LSB.AppendLine('   - Prefira agregações (COUNT, SUM, AVG, MIN, MAX) diretamente no SQL para totais e resumos (NUNCA some ou conte manualmente registros parciais).');
    LSB.AppendFormat('7. QUEBRA DE PÁGINA E PAGINAÇÃO DE RESULTADOS (LIMITE DE %d REGISTROS POR CONSULTA):',
      [Max(1, FMaxQueryRows)]);
    LSB.AppendLine;
    LSB.AppendFormat('   - Cada chamada a "%s" retorna no máximo %d registros por página.',
      [TOOL_EXECUTAR_SELECT, Max(1, FMaxQueryRows)]);
    LSB.AppendLine;
    LSB.AppendLine('   - Sempre que o retorno trouxer `"houve_quebra": true` (`"paginacao_necessaria": true`):');
    LSB.AppendFormat('     * Avise EXPLICITAMENTE ao usuário na resposta que **houve uma quebra no limite de %d registros** e que **é necessário paginar os resultados** para visualizar os demais registros (informe o intervalo exibido, ex.: 1 a %d, e pergunte se deseja ver a próxima página).',
      [Max(1, FMaxQueryRows), Max(1, FMaxQueryRows)]);
    LSB.AppendLine;
    if LEffMajor >= 3 then
      LSB.AppendFormat('     * Quando precisar buscar a próxima página (ex.: quando o usuário pedir a próxima página / restante dos dados), pagine usando `"SELECT FIRST %d SKIP <offset> ..."` ou `"... OFFSET <offset> ROWS FETCH FIRST %d ROWS ONLY"` SEMPRE com `ORDER BY` determinístico (ex.: chave primária/código) para não repetir nem pular linhas.',
        [Max(1, FMaxQueryRows), Max(1, FMaxQueryRows)])
    else
      LSB.AppendFormat('     * Quando precisar buscar a próxima página (ex.: quando o usuário pedir a próxima página / restante dos dados), pagine usando `"SELECT FIRST %d SKIP <offset> ..."` SEMPRE com `ORDER BY` determinístico (ex.: chave primária/código) para não repetir nem pular linhas.',
        [Max(1, FMaxQueryRows)]);
    LSB.AppendLine;
    LSB.AppendLine;
    LSB.AppendLine('====================================================================');
    LSB.AppendLine('REGRAS DE PENSAMENTO E APRESENTAÇÃO DA RESPOSTA (OBRIGATÓRIO)');
    LSB.AppendLine('====================================================================');
    LSB.AppendLine('- Você PODE exibir brevemente seu pensamento/raciocínio em linguagem natural enquanto analisa e cruza as informações (ex.: explicar o que está verificando para responder à pergunta).');
    LSB.AppendLine('- NUNCA exiba comandos SQL, trechos de código SQL ou nomes técnicos das ferramentas (tools).');
    LSB.AppendLine('- NUNCA mencione nem exiba mensagens de erro de SQL, falhas de coluna/sintaxe ou correções internas de tentativas anteriores; se precisar ajustar uma consulta internamente, prossiga com o raciocínio naturalmente sem citar qualquer erro.');

    if FExtraBusinessRules.Trim <> '' then
    begin
      LSB.AppendLine;
      LSB.AppendLine('REGRAS FIXAS GERAIS DA EMPRESA (PRIORIDADE MÁXIMA):');
      LSB.AppendLine(FExtraBusinessRules.Trim);
    end;

    if FArticles.Count > 0 then
    begin
      LSB.AppendLine;
      LSB.AppendLine('====================================================================');
      LSB.AppendLine('ÍNDICE DA BASE DE CONHECIMENTO DA EMPRESA (CONSULTA SOB DEMANDA)');
      LSB.AppendLine('====================================================================');
      LSB.AppendLine('Para economizar contexto, o detalhamento de tabelas, relacionamentos e séries/status de cada módulo está dividido nos artigos abaixo.');
      LSB.AppendLine('OBRIGATÓRIO: Sempre que a pergunta envolver algum dos módulos abaixo (e ele ainda não estiver carregado na sessão ativa), chame "' + TOOL_CONSULTAR_ARTIGO + '" passando o(s) código(s) correspondente(s) ANTES de montar o SQL! As regras retornadas pelo artigo têm PRIORIDADE MÁXIMA sobre qualquer regra geral.');
      for I := 0 to FArticles.Count - 1 do
      begin
        LSB.Append('  - [').Append(FArticles[I].Code).Append('] ').Append(FArticles[I].Title);
        if FArticles[I].Summary <> '' then
          LSB.Append(': ').Append(FArticles[I].Summary);
        if FArticles[I].LinkedTables <> '' then
          LSB.Append(' (Objetos: ').Append(FArticles[I].LinkedTables).Append(')');
        LSB.AppendLine;
      end;
    end;

    LHasActiveArticles := False;
    for I := 0 to FCachedArticleCodes.Count - 1 do
      for J := 0 to FArticles.Count - 1 do
        if SameText(FArticles[J].Code, FCachedArticleCodes[I]) then
          LHasActiveArticles := True;

    if LHasActiveArticles or (FCachedSessionSchemas.Count > 0) then
    begin
      LSB.AppendLine;
      LSB.AppendLine('====================================================================');
      LSB.AppendLine('CONTEXTO TÉCNICO JÁ CARREGADO NESTA SESSÃO (PRONTO PARA USO DIRETO)');
      LSB.AppendLine('====================================================================');
      LSB.AppendLine('Estes artigos e estruturas já foram lidos nesta conversa. Use-os diretamente em "' + TOOL_EXECUTAR_SELECT + '" sem precisar reconsultar "' + TOOL_CONSULTAR_ARTIGO + '" ou "' + TOOL_ESTRUTURA_TABS + '" para eles:');

      if LHasActiveArticles then
      begin
        LSB.AppendLine;
        LSB.AppendLine('REGRAS DOS ARTIGOS ATIVOS NESTA CONVERSA:');
        for I := 0 to FCachedArticleCodes.Count - 1 do
        begin
          for J := 0 to FArticles.Count - 1 do
          begin
            if SameText(FArticles[J].Code, FCachedArticleCodes[I]) then
            begin
              LSB.AppendLine('  [' + FArticles[J].Code + ' - ' + FArticles[J].Title + ']:');
              LSB.AppendLine('  ' + FArticles[J].Content);
              Break;
            end;
          end;
        end;
      end;

      if FCachedSessionSchemas.Count > 0 then
      begin
        LSB.AppendLine;
        LSB.AppendLine('ESTRUTURAS DE OBJETOS JÁ INSPECIONADAS NESTA CONVERSA:');
        for I := 0 to FCachedSessionSchemas.Count - 1 do
          LSB.AppendLine('  - ' + FCachedSessionSchemas[I].CompactSignature);
      end;
    end;

    if FLastTurnQueries.Count > 0 then
    begin
      LSB.AppendLine;
      LSB.AppendLine('====================================================================');
      LSB.AppendLine('MEMÓRIA TÉCNICA DA ÚLTIMA CONSULTA SQL DESTA SESSÃO (USO INTERNO)');
      LSB.AppendLine('====================================================================');
      LSB.AppendLine('Referência interna das últimas consultas SQL bem-sucedidas nesta conversa (NUNCA exiba SQL ao usuário).');
      LSB.AppendLine('Use esta memória se o usuário pedir "próxima página", "restante dos registros", novos filtros sobre o resultado anterior, detalhamento ou gráficos:');
      for I := 0 to FLastTurnQueries.Count - 1 do
      begin
        LQryMem := FLastTurnQueries[I];
        LSB.AppendFormat('  - Consulta #%d', [I + 1]);
        if LQryMem.Purpose <> '' then
          LSB.Append(' (' + LQryMem.Purpose + ')');
        LSB.AppendLine(':');
        LSB.AppendLine('    * SQL executado: ' + LQryMem.SQL);
        if LQryMem.ColumnsList <> '' then
          LSB.AppendLine('    * Colunas retornadas: ' + LQryMem.ColumnsList);
        if LQryMem.HasMoreRows then
          LSB.AppendFormat('    * Paginação: retornou %d linha(s) e ATINGIU O LIMITE DE %d (HOUVE QUEBRA / HÁ MAIS REGISTROS — para a próxima página mantenha exatamente os mesmos filtros WHERE e ORDER BY determinístico ajustando FIRST/SKIP ou OFFSET/FETCH).' + sLineBreak,
            [LQryMem.RowsReturned, LQryMem.MaxRowsLimit])
        else
          LSB.AppendFormat('    * Paginação: retornou %d linha(s) (resultado completo, sem quebra de página).' + sLineBreak,
            [LQryMem.RowsReturned]);
      end;
    end;

    if (FCachedTableNames.Count > 0) and (FCachedTableNames.Count <= 400) then
    begin
      LSB.AppendLine;
      LSB.AppendFormat('TABELAS EXISTENTES NO BANCO %s (%d tabelas):',
        [LVerUpper, FCachedTableNames.Count]);
      LSB.AppendLine;
      for I := 0 to FCachedTableNames.Count - 1 do
      begin
        if I > 0 then
          LSB.Append(', ');
        LSB.Append(FCachedTableNames[I]);
      end;
      LSB.AppendLine;
    end;

    if (FCachedViewNames.Count > 0) and (FCachedViewNames.Count <= 200) then
    begin
      LSB.AppendLine;
      LSB.AppendFormat('VIEWS EXISTENTES NO BANCO %s (%d views):',
        [LVerUpper, FCachedViewNames.Count]);
      LSB.AppendLine;
      for I := 0 to FCachedViewNames.Count - 1 do
      begin
        if I > 0 then
          LSB.Append(', ');
        LSB.Append(FCachedViewNames[I]);
      end;
      LSB.AppendLine;
    end;

    if (FCachedSelectableProcs.Count > 0) and (FCachedSelectableProcs.Count <= 300) then
    begin
      LSB.AppendLine;
      LSB.AppendFormat('STORED PROCEDURES SELECIONÁVEIS NO BANCO %s (%d procedures - inspecione com %s antes de usar SELECT * FROM PROC(...)):',
        [LVerUpper, FCachedSelectableProcs.Count, TOOL_ESTRUTURA_TABS]);
      LSB.AppendLine;
      for I := 0 to FCachedSelectableProcs.Count - 1 do
      begin
        if I > 0 then
          LSB.Append(', ');
        LSB.Append(FCachedSelectableProcs[I]);
      end;
      LSB.AppendLine;
    end;

    Result := LSB.ToString;
  finally
    LSB.Free;
  end;
end;

class function TTokensTokenFirebirdAIAgent.FormatFirebirdFieldType(ATypeCode, ASubType,
  ACharLen, APrecision, AScale: Integer): string;
var
  LScaleAbs, LPrec: Integer;
begin
  if (AScale < 0) and ((ATypeCode in [7, 8, 16, 26, 27]) or (ASubType in [1, 2])) then
  begin
    LScaleAbs := Abs(AScale);
    LPrec := APrecision;
    if LPrec <= 0 then
    begin
      case ATypeCode of
        7:  LPrec := 4;
        8:  LPrec := 9;
        26: LPrec := 38;
      else
        LPrec := 18;
      end;
    end;
    if ASubType = 2 then
      Exit(Format('DECIMAL(%d,%d)', [LPrec, LScaleAbs]))
    else
      Exit(Format('NUMERIC(%d,%d)', [LPrec, LScaleAbs]));
  end;

  case ATypeCode of
    7:   Result := 'SMALLINT';
    8:   Result := 'INTEGER';
    10:  Result := 'FLOAT';
    12:  Result := 'DATE';
    13:  Result := 'TIME';
    14:  Result := Format('CHAR(%d)', [Max(1, ACharLen)]);
    16:  Result := 'BIGINT';
    23:  Result := 'BOOLEAN';
    24:  Result := 'DECFLOAT(16)';
    25:  Result := 'DECFLOAT(34)';
    26:  Result := 'INT128';
    27:  Result := 'DOUBLE PRECISION';
    28:  Result := 'TIME WITH TIME ZONE';
    29:  Result := 'TIMESTAMP WITH TIME ZONE';
    35:  Result := 'TIMESTAMP';
    37:  Result := Format('VARCHAR(%d)', [Max(1, ACharLen)]);
    261:
      if ASubType = 1 then
        Result := 'BLOB TEXT'
      else
        Result := 'BLOB BINARY';
  else
    Result := Format('TYPE_%d', [ATypeCode]);
  end;
end;

class function TTokensTokenFirebirdAIAgent.StripCommentsAndStrings(const ASQL: string;
  AKeepQuotedIdentifiers: Boolean): string;
var
  LSB: TStringBuilder;
  I, LLen: Integer;
  C, NextC: Char;
begin
  LSB := TStringBuilder.Create(ASQL.Length);
  try
    I := 1;
    LLen := ASQL.Length;
    while I <= LLen do
    begin
      C := ASQL[I];
      if I < LLen then
        NextC := ASQL[I + 1]
      else
        NextC := #0;

      // Comentário de linha --
      if (C = '-') and (NextC = '-') then
      begin
        Inc(I, 2);
        while (I <= LLen) and (ASQL[I] <> #10) do
          Inc(I);
        LSB.Append(' ');
        Continue;
      end;

      // Comentário de bloco /* ... */
      if (C = '/') and (NextC = '*') then
      begin
        Inc(I, 2);
        while I <= LLen do
        begin
          if (I < LLen) and (ASQL[I] = '*') and (ASQL[I + 1] = '/') then
          begin
            Inc(I, 2);
            Break;
          end;
          Inc(I);
        end;
        LSB.Append(' ');
        Continue;
      end;

      // Literal string '...'
      if C = '''' then
      begin
        Inc(I);
        while I <= LLen do
        begin
          if ASQL[I] = '''' then
          begin
            if (I < LLen) and (ASQL[I + 1] = '''') then
            begin
              Inc(I, 2);
              Continue;
            end;
            Inc(I);
            Break;
          end;
          Inc(I);
        end;
        LSB.Append(' ');
        Continue;
      end;

      // Identificador entre aspas duplas "..."
      if C = '"' then
      begin
        Inc(I);
        if AKeepQuotedIdentifiers then
          LSB.Append(' ');
        while I <= LLen do
        begin
          if ASQL[I] = '"' then
          begin
            if (I < LLen) and (ASQL[I + 1] = '"') then
            begin
              if AKeepQuotedIdentifiers then
                LSB.Append('"');
              Inc(I, 2);
              Continue;
            end;
            Inc(I);
            Break;
          end;
          if AKeepQuotedIdentifiers then
            LSB.Append(ASQL[I]);
          Inc(I);
        end;
        LSB.Append(' ');
        Continue;
      end;

      LSB.Append(C);
      Inc(I);
    end;
    Result := LSB.ToString;
  finally
    LSB.Free;
  end;
end;

class function TTokensTokenFirebirdAIAgent.ContainsForbiddenKeyword(
  const ACleanSQL: string; out AKeyword: string): Boolean;
const
  FORBIDDEN: array[0..13] of string = (
    'INSERT', 'UPDATE', 'DELETE', 'DROP', 'ALTER', 'CREATE', 'RECREATE',
    'TRUNCATE', 'MERGE', 'GRANT', 'REVOKE', 'EXECUTE', 'COMMIT', 'ROLLBACK'
  );
var
  LUpper, LToken, LWord: string;
  I, LLen, LStart: Integer;
begin
  Result := False;
  AKeyword := '';
  LUpper := ACleanSQL.ToUpper;
  LLen := LUpper.Length;
  I := 1;
  while I <= LLen do
  begin
    if LUpper[I].IsLetter or (LUpper[I] = '_') or (LUpper[I] = '$') then
    begin
      LStart := I;
      while (I <= LLen) and (LUpper[I].IsLetterOrDigit or (LUpper[I] = '_') or (LUpper[I] = '$')) do
        Inc(I);
      LToken := LUpper.Substring(LStart - 1, I - LStart);
      for LWord in FORBIDDEN do
      begin
        if LToken = LWord then
        begin
          AKeyword := LWord;
          Exit(True);
        end;
      end;
    end
    else
      Inc(I);
  end;
  AKeyword := '';
end;

class procedure TTokensTokenFirebirdAIAgent.ValidateFirebirdSyntax(const ACleanSQL: string;
  AEngineMajor: Integer; const AEngineVersion: string);
var
  LUpper, LToken, LVerDisplay, LPaginationHint: string;
  I, LLen, LStart, LEffMajor: Integer;
begin
  LEffMajor := IfThen(AEngineMajor > 0, AEngineMajor, 2);
  if AEngineVersion.Trim <> '' then
    LVerDisplay := 'Firebird ' + AEngineVersion.Trim
  else if LEffMajor > 2 then
    LVerDisplay := Format('Firebird %d.0', [LEffMajor])
  else
    LVerDisplay := 'Firebird 2.5';

  if LEffMajor >= 3 then
    LPaginationHint := 'Use "SELECT FIRST N [SKIP M] ..." ou "OFFSET M ROWS FETCH FIRST N ROWS ONLY".'
  else
    LPaginationHint := 'Use "SELECT FIRST N [SKIP M] ..." logo após o SELECT.';

  LUpper := ACleanSQL.ToUpper;
  LLen := LUpper.Length;
  I := 1;
  while I <= LLen do
  begin
    if LUpper[I].IsLetter or (LUpper[I] = '_') or (LUpper[I] = '$') then
    begin
      LStart := I;
      while (I <= LLen) and (LUpper[I].IsLetterOrDigit or (LUpper[I] = '_') or (LUpper[I] = '$')) do
        Inc(I);
      LToken := LUpper.Substring(LStart - 1, I - LStart);

      if LToken = 'LIMIT' then
        raise ETokensTokenFirebirdAIException.CreateFmt(
          'Sintaxe incompatível com %s: "LIMIT" não existe no Firebird. %s',
          [LVerDisplay, LPaginationHint]);

      if LToken = 'ILIKE' then
        raise ETokensTokenFirebirdAIException.CreateFmt(
          'Sintaxe incompatível com %s: "ILIKE" não existe no Firebird. Use "campo CONTAINING ''termo''".',
          [LVerDisplay]);

      if (LEffMajor < 3) and ((LToken = 'ROW_NUMBER') or (LToken = 'DENSE_RANK')) then
        raise ETokensTokenFirebirdAIException.CreateFmt(
          'Sintaxe incompatível com %s: Window Functions (ROW_NUMBER / DENSE_RANK / OVER) só existem a partir do Firebird 3.0. Use GROUP BY, SELECT FIRST N ou subconsultas.',
          [LVerDisplay]);

      if (LToken = 'IFNULL') or (LToken = 'NVL') or (LToken = 'ISNULL') then
        raise ETokensTokenFirebirdAIException.CreateFmt(
          'Sintaxe incompatível com %s: "%s" não existe no Firebird. Use COALESCE(campo, valor_padrao).',
          [LVerDisplay, LToken]);

      if (LToken = 'STRING_AGG') or (LToken = 'GROUP_CONCAT') then
        raise ETokensTokenFirebirdAIException.CreateFmt(
          'Sintaxe incompatível com %s: "%s" não existe no Firebird. Use LIST(campo, '', '').',
          [LVerDisplay, LToken]);
    end
    else
      Inc(I);
  end;
end;

class procedure TTokensTokenFirebirdAIAgent.ValidateReadOnlySQL(const ASQL: string;
  AEngineMajor: Integer; const AEngineVersion: string);
var
  LClean, LTrimmedUpper, LForbiddenWord: string;
  LSemiPos: Integer;
begin
  LClean := StripCommentsAndStrings(ASQL, False).Trim;
  if LClean = '' then
    raise ETokensTokenFirebirdAIException.Create('Consulta SQL vazia.');

  // Remove ponto e vírgula final opcional, mas bloqueia múltiplos comandos
  if LClean.EndsWith(';') then
    LClean := LClean.Substring(0, LClean.Length - 1).Trim;

  LSemiPos := Pos(';', LClean);
  if LSemiPos > 0 then
    raise ETokensTokenFirebirdAIException.Create('Múltiplas instruções SQL não são permitidas.');

  LTrimmedUpper := LClean.ToUpper;
  if not (LTrimmedUpper.StartsWith('SELECT ') or
          LTrimmedUpper.StartsWith('SELECT' + #13) or
          LTrimmedUpper.StartsWith('SELECT' + #10) or
          LTrimmedUpper.StartsWith('SELECT' + #9) or
          LTrimmedUpper.StartsWith('WITH ')) then
    raise ETokensTokenFirebirdAIException.Create('Apenas instruções SELECT (ou WITH ... SELECT) são permitidas.');

  if ContainsForbiddenKeyword(LClean, LForbiddenWord) then
    raise ETokensTokenFirebirdAIException.CreateFmt(
      'Comando bloqueado por segurança: palavra-chave "%s" não permitida.', [LForbiddenWord]);

  ValidateFirebirdSyntax(LClean, AEngineMajor, AEngineVersion);
end;

procedure TTokensTokenFirebirdAIAgent.ValidateTablesWereInspected(const ASQL: string);
var
  LCleanUpper, LToken, LPrevWord: string;
  I, LLen, LStart: Integer;
  LExpectTable, LInFuncFrom: Boolean;
  LParenFuncStack: TList<Boolean>;
  LMissingTables, LCteNames: TStringList;
  LExpectCteName: Boolean;
begin
  if not FEnforceSchemaInspection then
    Exit;

  LoadTableCacheIfNeeded;
  if (FCachedTableNames.Count = 0) and (FCachedViewNames.Count = 0) and
     (FCachedAllProcs.Count = 0) then
    Exit;

  LCleanUpper := StripCommentsAndStrings(ASQL, True).ToUpper;
  LLen := LCleanUpper.Length;

  LParenFuncStack := TList<Boolean>.Create;
  LMissingTables := TStringList.Create;
  LCteNames := TStringList.Create;
  try
    LMissingTables.CaseSensitive := False;
    LMissingTables.Duplicates := dupIgnore;
    LMissingTables.Sorted := True;

    LCteNames.CaseSensitive := False;
    LCteNames.Duplicates := dupIgnore;
    LCteNames.Sorted := True;

    LExpectTable := False;
    LInFuncFrom := False;
    LPrevWord := '';
    LExpectCteName := False;

    I := 1;
    while I <= LLen do
    begin
      if LCleanUpper[I] = '(' then
      begin
        LParenFuncStack.Add(LInFuncFrom);
        LInFuncFrom := (LPrevWord = 'EXTRACT') or (LPrevWord = 'SUBSTRING') or
                       (LPrevWord = 'DATEDIFF') or (LPrevWord = 'TRIM');
        LExpectTable := False;
        LExpectCteName := False;
        LPrevWord := '(';
        Inc(I);
      end
      else if LCleanUpper[I] = ')' then
      begin
        if LParenFuncStack.Count > 0 then
        begin
          LInFuncFrom := LParenFuncStack[LParenFuncStack.Count - 1];
          LParenFuncStack.Delete(LParenFuncStack.Count - 1);
        end
        else
          LInFuncFrom := False;
        LExpectTable := False;
        LPrevWord := ')';
        Inc(I);
      end
      else if LCleanUpper[I].IsLetter or (LCleanUpper[I] = '_') or (LCleanUpper[I] = '$') then
      begin
        LStart := I;
        while (I <= LLen) and (LCleanUpper[I].IsLetterOrDigit or (LCleanUpper[I] = '_') or (LCleanUpper[I] = '$')) do
          Inc(I);
        LToken := LCleanUpper.Substring(LStart - 1, I - LStart);

        if LExpectCteName and (LToken <> 'RECURSIVE') then
        begin
          LCteNames.Add(LToken);
          LExpectCteName := False;
        end
        else if LExpectTable then
        begin
          if (LCteNames.IndexOf(LToken) < 0) and
             IsKnownSchemaObject(LToken) and
             (FInspectedTables.IndexOf(LToken) < 0) then
            LMissingTables.Add(LToken);
          LExpectTable := False;
        end;

        if LToken = 'WITH' then
          LExpectCteName := True
        else if ((LToken = 'FROM') and (not LInFuncFrom)) or (LToken = 'JOIN') then
          LExpectTable := True;

        LPrevWord := LToken;
      end
      else
      begin
        if (LCleanUpper[I] = ',') and (LParenFuncStack.Count = 0) and (LPrevWord = ')') then
          LExpectCteName := True;
        Inc(I);
      end;
    end;

    if LMissingTables.Count > 0 then
      raise ETokensTokenFirebirdAIException.CreateFmt(
        'REGRA OBRIGATÓRIA VIOLADA: Você tentou consultar objeto(s) sem ler a estrutura/parâmetros antes (%s). ' +
        'Chame obrigatoriamente "%s" passando [%s] antes de chamar "%s".',
        [LMissingTables.CommaText, TOOL_ESTRUTURA_TABS, LMissingTables.CommaText, TOOL_EXECUTAR_SELECT]);
  finally
    LCteNames.Free;
    LMissingTables.Free;
    LParenFuncStack.Free;
  end;
end;

function TTokensTokenFirebirdAIAgent.ToolBuscarTabelasOuColunas(const AArgsJSON: string;
  const AOnStepLog: TTokensTokenFBAgentLogProc): string;
var
  LArgsVal: TJSONValue;
  LTermo: string;
  LRespObj, LMatchObj: TJSONObject;
  LTablesArr, LViewsArr, LProcsArr, LColsArr: TJSONArray;
  LQry: TFDQuery;
  LTbl, LCol, LObjKind: string;
  LAddedProcs: TStringList;
begin
  LTermo := '';
  if AArgsJSON.Trim <> '' then
  begin
    LArgsVal := TJSONObject.ParseJSONValue(AArgsJSON);
    if LArgsVal <> nil then
    try
      if (LArgsVal is TJSONObject) and (TJSONObject(LArgsVal).GetValue('termo') <> nil) and
         not (TJSONObject(LArgsVal).GetValue('termo') is TJSONNull) then
        LTermo := TJSONObject(LArgsVal).GetValue('termo').Value.Trim;
    finally
      LArgsVal.Free;
    end;
  end;

  if Assigned(AOnStepLog) then
    AOnStepLog('Localizando tabelas, views e procedures no banco...');

  LoadTableCacheIfNeeded;

  LRespObj := TJSONObject.Create;
  LAddedProcs := TStringList.Create;
  try
    LAddedProcs.CaseSensitive := False;
    LRespObj.AddPair('ok', TJSONBool.Create(True));

    LTablesArr := TJSONArray.Create;
    LRespObj.AddPair('tabelas_encontradas', LTablesArr);
    for LTbl in FCachedTableNames do
    begin
      if (LTermo = '') or ContainsText(LTbl, LTermo) then
      begin
        LTablesArr.Add(LTbl);
        if LTablesArr.Count >= 100 then
          Break;
      end;
    end;

    LViewsArr := TJSONArray.Create;
    LRespObj.AddPair('views_encontradas', LViewsArr);
    for LTbl in FCachedViewNames do
    begin
      if (LTermo = '') or ContainsText(LTbl, LTermo) then
        LViewsArr.Add(LTbl);
    end;

    LProcsArr := TJSONArray.Create;
    LRespObj.AddPair('procedures_encontradas', LProcsArr);
    for LTbl in FCachedAllProcs do
    begin
      if (LTermo = '') or ContainsText(LTbl, LTermo) then
      begin
        LProcsArr.Add(LTbl);
        LAddedProcs.Add(LTbl);
      end;
    end;

    if LTermo <> '' then
    begin
      LColsArr := TJSONArray.Create;
      LRespObj.AddPair('colunas_encontradas', LColsArr);

      LQry := TFDQuery.Create(nil);
      try
        LQry.Connection := FConnection;

        // Colunas de Tabelas e Views
        LQry.SQL.Text :=
          'SELECT FIRST 80 ' +
          '  TRIM(RF.RDB$RELATION_NAME) AS OBJETO, ' +
          '  TRIM(RF.RDB$FIELD_NAME) AS COLUNA, ' +
          '  CASE WHEN R.RDB$VIEW_BLR IS NOT NULL THEN ''VIEW'' ELSE ''TABELA'' END AS TIPO_OBJ ' +
          'FROM RDB$RELATION_FIELDS RF ' +
          'JOIN RDB$RELATIONS R ON R.RDB$RELATION_NAME = RF.RDB$RELATION_NAME ' +
          'WHERE COALESCE(R.RDB$SYSTEM_FLAG, 0) = 0 ' +
          '  AND RF.RDB$FIELD_NAME CONTAINING :TERMO ' +
          'ORDER BY 1, RF.RDB$FIELD_POSITION';
        LQry.ParamByName('TERMO').AsString := LTermo.ToUpper;
        LQry.Open;
        while not LQry.Eof do
        begin
          LTbl := LQry.FieldByName('OBJETO').AsString.Trim;
          LCol := LQry.FieldByName('COLUNA').AsString.Trim;
          LObjKind := LQry.FieldByName('TIPO_OBJ').AsString.Trim;
          if IsTableAllowed(LTbl) then
          begin
            LMatchObj := TJSONObject.Create;
            LMatchObj.AddPair('objeto', LTbl);
            LMatchObj.AddPair('tipo', LObjKind);
            LMatchObj.AddPair('coluna', LCol);
            LColsArr.AddElement(LMatchObj);
          end;
          LQry.Next;
        end;

        // Também localiza procedures cujos parâmetros ou código SQL contenham o termo
        LQry.Close;
        LQry.SQL.Text :=
          'SELECT DISTINCT TRIM(P.RDB$PROCEDURE_NAME) AS PROC_NOME ' +
          'FROM RDB$PROCEDURES P ' +
          'LEFT JOIN RDB$PROCEDURE_PARAMETERS PP ON PP.RDB$PROCEDURE_NAME = P.RDB$PROCEDURE_NAME ' +
          IfThen(FEngineMajor >= 3, 'AND PP.RDB$PACKAGE_NAME IS NULL ', '') +
          'WHERE COALESCE(P.RDB$SYSTEM_FLAG, 0) = 0 ' +
          IfThen(FEngineMajor >= 3, 'AND P.RDB$PACKAGE_NAME IS NULL ', '') +
          '  AND (PP.RDB$PARAMETER_NAME CONTAINING :TERMO ' +
          '       OR P.RDB$PROCEDURE_SOURCE CONTAINING :TERMO) ' +
          'ORDER BY 1';
        LQry.ParamByName('TERMO').AsString := LTermo.ToUpper;
        LQry.Open;
        while not LQry.Eof do
        begin
          LTbl := LQry.FieldByName('PROC_NOME').AsString.Trim;
          if (LTbl <> '') and IsTableAllowed(LTbl) and (LAddedProcs.IndexOf(LTbl) < 0) then
          begin
            LProcsArr.Add(LTbl);
            LAddedProcs.Add(LTbl);
          end;
          LQry.Next;
        end;
      finally
        LQry.Free;
      end;
    end;

    Result := LRespObj.ToJSON;
  finally
    LAddedProcs.Free;
    LRespObj.Free;
  end;
end;

function TTokensTokenFirebirdAIAgent.ToolObterEstruturaTabelas(const AArgsJSON: string;
  const AOnStepLog: TTokensTokenFBAgentLogProc): string;
var
  LArgsVal, LTabsVal: TJSONValue;
  LTableList: TStringList;
  I: Integer;
  LTblName, LColType, LColLine, LDesc, LSourceSQL, LParamHint, LParamName: string;
  LPkListText, LCompactColsText, LCompactOutText, LCompactInText: string;
  LIsView, LSelectable: Boolean;
  LRespObj, LTblObj, LParamObj: TJSONObject;
  LResultArr, LColsArr, LPkArr, LInParamsArr, LOutColsArr: TJSONArray;
  LQryRelMeta, LQryCols, LQryPK, LQryCount, LQryProcMeta, LQryProcParams: TFDQuery;
begin
  LTableList := TStringList.Create;
  try
    LArgsVal := TJSONObject.ParseJSONValue(AArgsJSON);
    if LArgsVal <> nil then
    try
      if LArgsVal is TJSONObject then
      begin
        LTabsVal := TJSONObject(LArgsVal).GetValue('tabelas');
        if LTabsVal = nil then
          LTabsVal := TJSONObject(LArgsVal).GetValue('objetos');

        if LTabsVal is TJSONArray then
        begin
          for I := 0 to TJSONArray(LTabsVal).Count - 1 do
            LTableList.Add(TJSONArray(LTabsVal).Items[I].Value.Trim.ToUpper);
        end
        else if (LTabsVal <> nil) and not (LTabsVal is TJSONNull) then
          LTableList.Add(LTabsVal.Value.Trim.ToUpper);
      end;
    finally
      LArgsVal.Free;
    end;

    if LTableList.Count = 0 then
      Exit('{"ok":false,"erro":"Nenhum objeto informado no parâmetro tabelas."}');

    if Assigned(AOnStepLog) then
      AOnStepLog('Analisando estrutura de tabelas, views e procedures...');

    LoadTableCacheIfNeeded;

    LRespObj := TJSONObject.Create;
    LQryRelMeta := TFDQuery.Create(nil);
    LQryCols := TFDQuery.Create(nil);
    LQryPK := TFDQuery.Create(nil);
    LQryCount := TFDQuery.Create(nil);
    LQryProcMeta := TFDQuery.Create(nil);
    LQryProcParams := TFDQuery.Create(nil);
    try
      LQryRelMeta.Connection := FConnection;
      LQryCols.Connection := FConnection;
      LQryPK.Connection := FConnection;
      LQryCount.Connection := FConnection;
      LQryProcMeta.Connection := FConnection;
      LQryProcParams.Connection := FConnection;

      LQryRelMeta.SQL.Text :=
        'SELECT ' +
        '  CASE WHEN RDB$VIEW_BLR IS NOT NULL THEN 1 ELSE 0 END AS IS_VIEW, ' +
        '  RDB$VIEW_SOURCE ' +
        'FROM RDB$RELATIONS ' +
        'WHERE RDB$RELATION_NAME = :TABELA';

      LQryCols.SQL.Text :=
        'SELECT ' +
        '  TRIM(RF.RDB$FIELD_NAME) AS COLUNA, ' +
        '  F.RDB$FIELD_TYPE AS TIPO_COD, ' +
        '  COALESCE(F.RDB$FIELD_SUB_TYPE, 0) AS SUBTIPO, ' +
        '  COALESCE(F.RDB$CHARACTER_LENGTH, F.RDB$FIELD_LENGTH, 0) AS TAM_CHARS, ' +
        '  COALESCE(F.RDB$FIELD_PRECISION, 0) AS PRECISAO, ' +
        '  COALESCE(F.RDB$FIELD_SCALE, 0) AS ESCALA, ' +
        '  COALESCE(RF.RDB$NULL_FLAG, 0) AS NOT_NULL, ' +
        '  TRIM(COALESCE(CAST(RF.RDB$DESCRIPTION AS VARCHAR(200)), '''')) AS DESCRICAO ' +
        'FROM RDB$RELATION_FIELDS RF ' +
        'JOIN RDB$FIELDS F ON F.RDB$FIELD_NAME = RF.RDB$FIELD_SOURCE ' +
        'WHERE RF.RDB$RELATION_NAME = :TABELA ' +
        'ORDER BY RF.RDB$FIELD_POSITION';

      LQryPK.SQL.Text :=
        'SELECT TRIM(SG.RDB$FIELD_NAME) AS COLUNA_PK ' +
        'FROM RDB$RELATION_CONSTRAINTS RC ' +
        'JOIN RDB$INDEX_SEGMENTS SG ON SG.RDB$INDEX_NAME = RC.RDB$INDEX_NAME ' +
        'WHERE RC.RDB$RELATION_NAME = :TABELA ' +
        '  AND RC.RDB$CONSTRAINT_TYPE = ''PRIMARY KEY'' ' +
        'ORDER BY SG.RDB$FIELD_POSITION';

      LQryProcMeta.SQL.Text :=
        'SELECT ' +
        '  COALESCE(RDB$PROCEDURE_INPUTS, 0) AS INPUTS, ' +
        '  COALESCE(RDB$PROCEDURE_OUTPUTS, 0) AS OUTPUTS, ' +
        '  RDB$PROCEDURE_SOURCE ' +
        'FROM RDB$PROCEDURES ' +
        'WHERE RDB$PROCEDURE_NAME = :PROC' +
        IfThen(FEngineMajor >= 3, ' AND RDB$PACKAGE_NAME IS NULL', '');

      LQryProcParams.SQL.Text :=
        'SELECT ' +
        '  TRIM(PP.RDB$PARAMETER_NAME) AS PARAM_NOME, ' +
        '  COALESCE(PP.RDB$PARAMETER_TYPE, 0) AS PARAM_DIR, ' +
        '  COALESCE(PP.RDB$PARAMETER_NUMBER, 0) AS PARAM_ORDEM, ' +
        '  F.RDB$FIELD_TYPE AS TIPO_COD, ' +
        '  COALESCE(F.RDB$FIELD_SUB_TYPE, 0) AS SUBTIPO, ' +
        '  COALESCE(F.RDB$CHARACTER_LENGTH, F.RDB$FIELD_LENGTH, 0) AS TAM_CHARS, ' +
        '  COALESCE(F.RDB$FIELD_PRECISION, 0) AS PRECISAO, ' +
        '  COALESCE(F.RDB$FIELD_SCALE, 0) AS ESCALA ' +
        'FROM RDB$PROCEDURE_PARAMETERS PP ' +
        'JOIN RDB$FIELDS F ON F.RDB$FIELD_NAME = PP.RDB$FIELD_SOURCE ' +
        'WHERE PP.RDB$PROCEDURE_NAME = :PROC ' +
        IfThen(FEngineMajor >= 3, 'AND PP.RDB$PACKAGE_NAME IS NULL ', '') +
        'ORDER BY PP.RDB$PARAMETER_TYPE, PP.RDB$PARAMETER_NUMBER';

      LRespObj.AddPair('ok', TJSONBool.Create(True));
      LResultArr := TJSONArray.Create;
      LRespObj.AddPair('objetos', LResultArr);

      for I := 0 to Min(LTableList.Count - 1, 15) do
      begin
        LTblName := LTableList[I];
        LTblObj := TJSONObject.Create;
        LResultArr.AddElement(LTblObj);
        LTblObj.AddPair('objeto', LTblName);

        if not IsTableAllowed(LTblName) then
        begin
          LTblObj.AddPair('erro', 'Acesso a este objeto não permitido.');
          Continue;
        end;

        // 1. Verifica se é TABELA ou VIEW em RDB$RELATIONS
        LQryRelMeta.Close;
        LQryRelMeta.ParamByName('TABELA').AsString := LTblName;
        LQryRelMeta.Open;

        if not LQryRelMeta.Eof then
        begin
          LIsView := LQryRelMeta.FieldByName('IS_VIEW').AsInteger = 1;
          LTblObj.AddPair('existe', TJSONBool.Create(True));
          if LIsView then
            LTblObj.AddPair('tipo_objeto', 'VIEW')
          else
            LTblObj.AddPair('tipo_objeto', 'TABELA');

          if FInspectedTables.IndexOf(LTblName) < 0 then
            FInspectedTables.Add(LTblName);

          LPkListText := '';
          if not LIsView then
          begin
            LPkArr := TJSONArray.Create;
            LTblObj.AddPair('chave_primaria', LPkArr);
            LQryPK.Close;
            LQryPK.ParamByName('TABELA').AsString := LTblName;
            LQryPK.Open;
            while not LQryPK.Eof do
            begin
              LPkArr.Add(LQryPK.FieldByName('COLUNA_PK').AsString.Trim);
              if LPkListText <> '' then
                LPkListText := LPkListText + ', ';
              LPkListText := LPkListText + LQryPK.FieldByName('COLUNA_PK').AsString.Trim;
              LQryPK.Next;
            end;
          end
          else
          begin
            LSourceSQL := LQryRelMeta.FieldByName('RDB$VIEW_SOURCE').AsString.Trim;
            if LSourceSQL <> '' then
            begin
              if LSourceSQL.Length > 4500 then
                LSourceSQL := LSourceSQL.Substring(0, 4500) + '...';
              LTblObj.AddPair('fonte_sql', LSourceSQL);
            end;
          end;

          try
            LQryCount.Close;
            LQryCount.SQL.Text := Format('SELECT COUNT(*) AS TOTAL FROM "%s"',
              [StringReplace(LTblName, '"', '', [rfReplaceAll])]);
            LQryCount.Open;
            LTblObj.AddPair('total_registros', TJSONNumber.Create(LQryCount.FieldByName('TOTAL').AsLargeInt));
          except
            // Ignora falha de contagem caso view exija contexto especial
          end;

          LQryCols.Close;
          LQryCols.ParamByName('TABELA').AsString := LTblName;
          LQryCols.Open;

          LColsArr := TJSONArray.Create;
          LTblObj.AddPair('colunas', LColsArr);
          LCompactColsText := '';
          while not LQryCols.Eof do
          begin
            LColType := FormatFirebirdFieldType(
              LQryCols.FieldByName('TIPO_COD').AsInteger,
              LQryCols.FieldByName('SUBTIPO').AsInteger,
              LQryCols.FieldByName('TAM_CHARS').AsInteger,
              LQryCols.FieldByName('PRECISAO').AsInteger,
              LQryCols.FieldByName('ESCALA').AsInteger
            );

            LColLine := LQryCols.FieldByName('COLUNA').AsString.Trim + ' ' + LColType;
            if LCompactColsText <> '' then
              LCompactColsText := LCompactColsText + ', ';
            if LCompactColsText.Length < 2600 then
              LCompactColsText := LCompactColsText + LColLine
            else
              LCompactColsText := LCompactColsText + LQryCols.FieldByName('COLUNA').AsString.Trim;

            if LQryCols.FieldByName('NOT_NULL').AsInteger = 1 then
              LColLine := LColLine + ' NOT NULL';

            LDesc := LQryCols.FieldByName('DESCRICAO').AsString.Trim;
            if LDesc <> '' then
              LColLine := LColLine + ' -- ' + LDesc;

            LColsArr.Add(LColLine);
            LQryCols.Next;
          end;

          UpsertSessionCachedSchema(
            LTblName,
            IfThen(LIsView, 'VIEW', 'TABELA'),
            Format('[%s] %s%s -> Colunas: %s',
              [IfThen(LIsView, 'VIEW', 'TABELA'),
               LTblName,
               IfThen(LPkListText <> '', ' (PK: ' + LPkListText + ')', ''),
               LCompactColsText])
          );
          Continue;
        end;

        // 2. Verifica se é STORED PROCEDURE em RDB$PROCEDURES
        LQryProcMeta.Close;
        LQryProcMeta.ParamByName('PROC').AsString := LTblName;
        LQryProcMeta.Open;

        if not LQryProcMeta.Eof then
        begin
          LTblObj.AddPair('existe', TJSONBool.Create(True));
          LTblObj.AddPair('tipo_objeto', 'PROCEDURE');
          LSelectable := LQryProcMeta.FieldByName('OUTPUTS').AsInteger > 0;
          LTblObj.AddPair('selecionavel', TJSONBool.Create(LSelectable));

          if FInspectedTables.IndexOf(LTblName) < 0 then
            FInspectedTables.Add(LTblName);

          LInParamsArr := TJSONArray.Create;
          LOutColsArr := TJSONArray.Create;
          LTblObj.AddPair('parametros_entrada', LInParamsArr);
          LTblObj.AddPair('colunas_saida', LOutColsArr);

          LParamHint := '';
          LCompactInText := '';
          LCompactOutText := '';
          LQryProcParams.Close;
          LQryProcParams.ParamByName('PROC').AsString := LTblName;
          LQryProcParams.Open;
          while not LQryProcParams.Eof do
          begin
            LParamName := LQryProcParams.FieldByName('PARAM_NOME').AsString.Trim;
            LColType := FormatFirebirdFieldType(
              LQryProcParams.FieldByName('TIPO_COD').AsInteger,
              LQryProcParams.FieldByName('SUBTIPO').AsInteger,
              LQryProcParams.FieldByName('TAM_CHARS').AsInteger,
              LQryProcParams.FieldByName('PRECISAO').AsInteger,
              LQryProcParams.FieldByName('ESCALA').AsInteger
            );

            LParamObj := TJSONObject.Create;
            LParamObj.AddPair('ordem', TJSONNumber.Create(LQryProcParams.FieldByName('PARAM_ORDEM').AsInteger + 1));
            LParamObj.AddPair('nome', LParamName);
            LParamObj.AddPair('tipo', LColType);

            if LQryProcParams.FieldByName('PARAM_DIR').AsInteger = 0 then
            begin
              LInParamsArr.AddElement(LParamObj);
              if LParamHint <> '' then
                LParamHint := LParamHint + ', ';
              LParamHint := LParamHint + ':' + LParamName;
              if LCompactInText <> '' then
                LCompactInText := LCompactInText + ', ';
              LCompactInText := LCompactInText +
                IntToStr(LQryProcParams.FieldByName('PARAM_ORDEM').AsInteger + 1) + ':' +
                LParamName + ' ' + LColType;
            end
            else
            begin
              LOutColsArr.AddElement(LParamObj);
              if LCompactOutText <> '' then
                LCompactOutText := LCompactOutText + ', ';
              LCompactOutText := LCompactOutText + LParamName + ' ' + LColType;
            end;

            LQryProcParams.Next;
          end;

          UpsertSessionCachedSchema(
            LTblName,
            'PROCEDURE',
            Format('[PROCEDURE%s] %s -> Entrada(%s) | Saída(%s)',
              [IfThen(LSelectable, ' SELECIONÁVEL', ''),
               LTblName,
               IfThen(LCompactInText <> '', LCompactInText, 'nenhum'),
               IfThen(LCompactOutText <> '', LCompactOutText, 'nenhuma')])
          );

          if LSelectable then
          begin
            if LParamHint <> '' then
              LTblObj.AddPair('como_consultar_sql', Format('SELECT * FROM %s(%s)', [LTblName, LParamHint]))
            else
              LTblObj.AddPair('como_consultar_sql', 'SELECT * FROM ' + LTblName);
          end;

          LSourceSQL := LQryProcMeta.FieldByName('RDB$PROCEDURE_SOURCE').AsString.Trim;
          if LSourceSQL <> '' then
          begin
            if LSourceSQL.Length > 4500 then
              LSourceSQL := LSourceSQL.Substring(0, 4500) + '...';
            LTblObj.AddPair('fonte_sql', LSourceSQL);
          end;

          Continue;
        end;

        LTblObj.AddPair('existe', TJSONBool.Create(False));
      end;

      Result := LRespObj.ToJSON;
    finally
      LQryProcParams.Free;
      LQryProcMeta.Free;
      LQryCount.Free;
      LQryPK.Free;
      LQryCols.Free;
      LQryRelMeta.Free;
      LRespObj.Free;
    end;
  finally
    LTableList.Free;
  end;
end;

function TTokensTokenFirebirdAIAgent.ToolExecutarSelect(const AArgsJSON: string;
  const AOnStepLog: TTokensTokenFBAgentLogProc): string;
var
  LArgsVal: TJSONValue;
  LArgsObj, LRespObj, LRowObj: TJSONObject;
  LRowsArr: TJSONArray;
  LSQL, LMotivo, LStrVal, LPaginationSqlHint, LColsHeader: string;
  LQry: TFDQuery;
  LRowCount, FIdx, LEffMaxRows: Integer;
  LHasMore: Boolean;
  LField: TField;
  LFormatSettings: TFormatSettings;
  LExecInfo: TTokensTokenExecutedQueryInfo;
begin
  LSQL := '';
  LMotivo := '';

  LArgsVal := TJSONObject.ParseJSONValue(AArgsJSON);
  if LArgsVal <> nil then
  try
    if LArgsVal is TJSONObject then
    begin
      LArgsObj := TJSONObject(LArgsVal);
      if (LArgsObj.GetValue('sql') <> nil) and not (LArgsObj.GetValue('sql') is TJSONNull) then
        LSQL := LArgsObj.GetValue('sql').Value.Trim;
      if (LArgsObj.GetValue('motivo') <> nil) and not (LArgsObj.GetValue('motivo') is TJSONNull) then
        LMotivo := LArgsObj.GetValue('motivo').Value.Trim;
    end;
  finally
    LArgsVal.Free;
  end;

  LRespObj := TJSONObject.Create;
  try
    try
      LoadTableCacheIfNeeded;
      ValidateReadOnlySQL(LSQL, FEngineMajor, FEngineVersion);
      ValidateTablesWereInspected(LSQL);
      if LSQL.EndsWith(';') then
        LSQL := LSQL.Substring(0, LSQL.Length - 1).Trim;

      if Assigned(AOnStepLog) then
      begin
        if LMotivo <> '' then
          AOnStepLog('Consultando dados: ' + LMotivo)
        else
          AOnStepLog('Consultando dados no banco...');
      end;

      LFormatSettings := TFormatSettings.Invariant;
      LEffMaxRows := Max(1, FMaxQueryRows);
      LQry := TFDQuery.Create(nil);
      try
        LQry.Connection := FConnection;
        LQry.Transaction := FReadOnlyTx;
        // IMPORTANTE: Não usar FetchOptions.RecsMax > 0 no driver Firebird do FireDAC!
        // O FireDAC anexa automaticamente "ROWS 1 TO N" ao final do SQL quando RecsMax > 0,
        // causando erro "-104 Token unknown ROWS" sempre que a consulta usa "SELECT FIRST N".
        LQry.ResourceOptions.PreprocessCmdText := False;
        LQry.FetchOptions.Mode := fmOnDemand;
        LQry.FetchOptions.RowsetSize := LEffMaxRows + 1;
        LQry.FetchOptions.Unidirectional := True;
        LQry.SQL.Text := LSQL;
        LQry.Open;

        LRowsArr := TJSONArray.Create;
        LRowCount := 0;
        LHasMore := False;
        LColsHeader := '';
        for FIdx := 0 to LQry.FieldCount - 1 do
        begin
          if LColsHeader <> '' then
            LColsHeader := LColsHeader + ', ';
          LColsHeader := LColsHeader + LQry.Fields[FIdx].FieldName;
        end;

        while not LQry.Eof do
        begin
          if LRowCount >= LEffMaxRows then
          begin
            LHasMore := True;
            Break;
          end;

          LRowObj := TJSONObject.Create;
          LRowsArr.AddElement(LRowObj);

          for FIdx := 0 to LQry.FieldCount - 1 do
          begin
            LField := LQry.Fields[FIdx];
            if LField.IsNull then
            begin
              LRowObj.AddPair(LField.FieldName, TJSONNull.Create);
              Continue;
            end;

            case LField.DataType of
              ftSmallint, ftInteger, ftWord, ftShortint, ftByte:
                LRowObj.AddPair(LField.FieldName, TJSONNumber.Create(LField.AsInteger));

              ftLargeint:
                LRowObj.AddPair(LField.FieldName, TJSONNumber.Create(LField.AsLargeInt));

              ftFMTBcd:
                LRowObj.AddPair(LField.FieldName,
                  TJSONNumber.Create(BcdToStr(LField.AsBCD, LFormatSettings)));

              ftFloat, ftCurrency, ftBCD, ftSingle, ftExtended:
                LRowObj.AddPair(LField.FieldName,
                  TJSONNumber.Create(FloatToStr(LField.AsExtended, LFormatSettings)));

              ftBoolean:
                LRowObj.AddPair(LField.FieldName, TJSONBool.Create(LField.AsBoolean));

              ftDate:
                LRowObj.AddPair(LField.FieldName,
                  FormatDateTime('yyyy-mm-dd', LField.AsDateTime));

              ftTime:
                LRowObj.AddPair(LField.FieldName,
                  FormatDateTime('hh:nn:ss', LField.AsDateTime));

              ftDateTime, ftTimeStamp, ftTimeStampOffset:
                LRowObj.AddPair(LField.FieldName,
                  FormatDateTime('yyyy-mm-dd hh:nn:ss', LField.AsDateTime));

              ftBlob, ftGraphic, ftVarBytes, ftBytes:
                LRowObj.AddPair(LField.FieldName, '[BLOB BINARIO]');
            else
              begin
                LStrVal := TrimRight(LField.AsString);
                if (FMaxFieldTextLength > 0) and (LStrVal.Length > FMaxFieldTextLength) then
                  LStrVal := LStrVal.Substring(0, FMaxFieldTextLength) + '...';
                LRowObj.AddPair(LField.FieldName, LStrVal);
              end;
            end;
          end;

          Inc(LRowCount);
          LQry.Next;
        end;

        LRespObj.AddPair('ok', TJSONBool.Create(True));
        LRespObj.AddPair('linhas_retornadas', TJSONNumber.Create(LRowCount));
        if LHasMore then
        begin
          if FEngineMajor >= 3 then
            LPaginationSqlHint := Format(
              'SELECT FIRST %d SKIP <offset> ... (ou ... OFFSET <offset> ROWS FETCH FIRST %d ROWS ONLY)',
              [LEffMaxRows, LEffMaxRows])
          else
            LPaginationSqlHint := Format('SELECT FIRST %d SKIP <offset> ...', [LEffMaxRows]);

          LRespObj.AddPair('truncado_em', TJSONNumber.Create(LEffMaxRows));
          LRespObj.AddPair('houve_quebra', TJSONBool.Create(True));
          LRespObj.AddPair('paginacao_necessaria', TJSONBool.Create(True));
          LRespObj.AddPair('aviso_quebra',
            Format(
              'Houve uma quebra nos resultados: o limite de %d registros por consulta foi atingido e existem mais registros no banco. ' +
              'Precisamos paginar os resultados: avise claramente ao usuário que houve uma quebra em %d registros e pergunte se deseja visualizar a próxima página, ' +
              'ou busque a próxima página com %s mantendo um ORDER BY determinístico quando solicitado.',
              [LEffMaxRows, LEffMaxRows, LPaginationSqlHint]));
        end
        else
          LRespObj.AddPair('houve_quebra', TJSONBool.Create(False));
        LRespObj.AddPair('dados', LRowsArr);

        while FCurrentTurnQueries.Count >= MAX_SESSION_LAST_QUERIES do
          FCurrentTurnQueries.Delete(0);
        LExecInfo.SQL := LSQL;
        LExecInfo.Purpose := LMotivo;
        LExecInfo.ColumnsList := LColsHeader;
        LExecInfo.RowsReturned := LRowCount;
        LExecInfo.MaxRowsLimit := LEffMaxRows;
        LExecInfo.HasMoreRows := LHasMore;
        FCurrentTurnQueries.Add(LExecInfo);

        if Assigned(AOnStepLog) then
          AOnStepLog('Processando resposta...');
      finally
        LQry.Free;
      end;
    except
      on E: Exception do
      begin
        LRespObj.AddPair('ok', TJSONBool.Create(False));
        LRespObj.AddPair('erro_firebird', E.Message);
        LRespObj.AddPair('sql_tentado', LSQL);
        if Assigned(AOnStepLog) then
          AOnStepLog('Ajustando consulta...');
      end;
    end;

    Result := LRespObj.ToJSON;
  finally
    LRespObj.Free;
  end;
end;

function TTokensTokenFirebirdAIAgent.ToolConsultarArtigoERP(const AArgsJSON: string;
  const AOnStepLog: TTokensTokenFBAgentLogProc): string;
var
  LArgsVal, LCodesVal, LSchemaParsed: TJSONValue;
  LReqCodes, LLinkedTables, LMatchedCodes: TStringList;
  LRespObj, LArtObj, LSchemaReqObj: TJSONObject;
  LFoundArr, LNotFoundArr, LSchemaTabsArr: TJSONArray;
  I, J: Integer;
  LReqCode, LToken, LSchemaRaw: string;
  LArt: TTokensTokenKnowledgeArticle;
  LParts: TArray<string>;
  LFoundThisCode: Boolean;
begin
  LReqCodes := TStringList.Create;
  LLinkedTables := TStringList.Create;
  LMatchedCodes := TStringList.Create;
  try
    LReqCodes.CaseSensitive := False;
    LReqCodes.Duplicates := dupIgnore;

    LLinkedTables.CaseSensitive := False;
    LLinkedTables.Duplicates := dupIgnore;
    LLinkedTables.Sorted := True;

    LMatchedCodes.CaseSensitive := False;
    LMatchedCodes.Duplicates := dupIgnore;
    LMatchedCodes.Sorted := True;

    if AArgsJSON.Trim <> '' then
    begin
      LArgsVal := TJSONObject.ParseJSONValue(AArgsJSON);
      if LArgsVal <> nil then
      try
        if LArgsVal is TJSONObject then
        begin
          LCodesVal := TJSONObject(LArgsVal).GetValue('codigos');
          if LCodesVal = nil then
            LCodesVal := TJSONObject(LArgsVal).GetValue('codigo');

          if LCodesVal is TJSONArray then
          begin
            for I := 0 to TJSONArray(LCodesVal).Count - 1 do
              if TJSONArray(LCodesVal).Items[I].Value.Trim <> '' then
                LReqCodes.Add(TJSONArray(LCodesVal).Items[I].Value.Trim.ToUpper);
          end
          else if (LCodesVal <> nil) and not (LCodesVal is TJSONNull) then
          begin
            if LCodesVal.Value.Trim <> '' then
              LReqCodes.Add(LCodesVal.Value.Trim.ToUpper);
          end;
        end;
      finally
        LArgsVal.Free;
      end;
    end;

    if Assigned(AOnStepLog) then
      AOnStepLog('Consultando artigo de negócio da empresa...');

    LRespObj := TJSONObject.Create;
    try
      LRespObj.AddPair('ok', TJSONBool.Create(True));
      LFoundArr := TJSONArray.Create;
      LRespObj.AddPair('artigos', LFoundArr);
      LNotFoundArr := TJSONArray.Create;

      // Se nenhum código foi especificado, retorna apenas a lista resumida disponível
      if LReqCodes.Count = 0 then
      begin
        for I := 0 to FArticles.Count - 1 do
        begin
          LArt := FArticles[I];
          LArtObj := TJSONObject.Create;
          LArtObj.AddPair('codigo', LArt.Code);
          LArtObj.AddPair('titulo', LArt.Title);
          LArtObj.AddPair('resumo', LArt.Summary);
          LFoundArr.AddElement(LArtObj);
        end;
        LNotFoundArr.Free;
        Exit(LRespObj.ToJSON);
      end;

      for I := 0 to LReqCodes.Count - 1 do
      begin
        LReqCode := LReqCodes[I];
        LFoundThisCode := False;

        // 1. Busca exata por código
        for J := 0 to FArticles.Count - 1 do
        begin
          LArt := FArticles[J];
          if SameText(LArt.Code, LReqCode) then
          begin
            LFoundThisCode := True;
            if LMatchedCodes.IndexOf(LArt.Code) < 0 then
            begin
              LMatchedCodes.Add(LArt.Code);
              TouchSessionArticleCode(LArt.Code);
              LArtObj := TJSONObject.Create;
              LArtObj.AddPair('codigo', LArt.Code);
              LArtObj.AddPair('titulo', LArt.Title);
              if LArt.LinkedTables <> '' then
                LArtObj.AddPair('tabelas_vinculadas', LArt.LinkedTables);
              LArtObj.AddPair('regras_obrigatorias_empresa', LArt.Content);
              LFoundArr.AddElement(LArtObj);

              if LArt.LinkedTables <> '' then
              begin
                LParts := LArt.LinkedTables.Split([',', ';', ' ']);
                for LToken in LParts do
                  if LToken.Trim <> '' then
                    LLinkedTables.Add(LToken.Trim.ToUpper);
              end;
            end;
          end;
        end;

        // 2. Fallback por aproximação caso o modelo tenha enviado parte do código/título
        if not LFoundThisCode then
        begin
          for J := 0 to FArticles.Count - 1 do
          begin
            LArt := FArticles[J];
            if ContainsText(LArt.Code, LReqCode) or ContainsText(LReqCode, LArt.Code) or
               ContainsText(LArt.Title, LReqCode) then
            begin
              LFoundThisCode := True;
              if LMatchedCodes.IndexOf(LArt.Code) < 0 then
              begin
                LMatchedCodes.Add(LArt.Code);
                LArtObj := TJSONObject.Create;
                LArtObj.AddPair('codigo', LArt.Code);
                LArtObj.AddPair('titulo', LArt.Title);
                if LArt.LinkedTables <> '' then
                  LArtObj.AddPair('tabelas_vinculadas', LArt.LinkedTables);
                LArtObj.AddPair('regras_obrigatorias_empresa', LArt.Content);
                LFoundArr.AddElement(LArtObj);

                if LArt.LinkedTables <> '' then
                begin
                  LParts := LArt.LinkedTables.Split([',', ';', ' ']);
                  for LToken in LParts do
                    if LToken.Trim <> '' then
                      LLinkedTables.Add(LToken.Trim.ToUpper);
                end;
              end;
            end;
          end;
        end;

        if not LFoundThisCode then
          LNotFoundArr.Add(LReqCode);
      end;

      if LNotFoundArr.Count > 0 then
        LRespObj.AddPair('codigos_nao_encontrados', LNotFoundArr)
      else
        LNotFoundArr.Free;

      // Bônus: já inspeciona automaticamente no Firebird a estrutura real das tabelas vinculadas!
      if LLinkedTables.Count > 0 then
      begin
        LSchemaReqObj := TJSONObject.Create;
        try
          LSchemaTabsArr := TJSONArray.Create;
          for I := 0 to LLinkedTables.Count - 1 do
            LSchemaTabsArr.Add(LLinkedTables[I]);
          LSchemaReqObj.AddPair('tabelas', LSchemaTabsArr);
          LSchemaRaw := ToolObterEstruturaTabelas(LSchemaReqObj.ToJSON, AOnStepLog);
        finally
          LSchemaReqObj.Free;
        end;

        LSchemaParsed := TJSONObject.ParseJSONValue(LSchemaRaw);
        if LSchemaParsed <> nil then
          LRespObj.AddPair('estruturas_firebird_vinculadas', LSchemaParsed);
      end;

      Result := LRespObj.ToJSON;
    finally
      LRespObj.Free;
    end;
  finally
    LMatchedCodes.Free;
    LLinkedTables.Free;
    LReqCodes.Free;
  end;
end;

procedure TTokensTokenFirebirdAIAgent.EmitDebug(AKind: TTokensTokenFBAgentDebugKind;
  const ATitle: string; const ADetails: string);
begin
  if Assigned(FOnDebugLog) then
    FOnDebugLog(AKind, ATitle, ADetails);
end;

class function TTokensTokenFirebirdAIAgent.FormatDebugJSON(const ARawJSON: string;
  AMaxLen: Integer): string;
var
  LVal: TJSONValue;
  LFormatted: string;
begin
  LFormatted := ARawJSON.Trim;
  if LFormatted = '' then
    Exit('(vazio)');

  LVal := TJSONObject.ParseJSONValue(LFormatted);
  if LVal <> nil then
  try
    LFormatted := LVal.Format(2);
  finally
    LVal.Free;
  end;

  if (AMaxLen > 0) and (LFormatted.Length > AMaxLen) then
    Result := LFormatted.Substring(0, AMaxLen) + sLineBreak +
      Format('... [truncado em %d de %d caracteres]', [AMaxLen, LFormatted.Length])
  else
    Result := LFormatted;
end;

function TTokensTokenFirebirdAIAgent.ExecuteToolCall(const AToolCall: TTokensTokenLLMToolCall;
  const AOnStepLog: TTokensTokenFBAgentLogProc): string;
begin
  if SameText(AToolCall.FunctionName, TOOL_CONSULTAR_ARTIGO) then
    Result := ToolConsultarArtigoERP(AToolCall.ArgumentsJSON, AOnStepLog)
  else if SameText(AToolCall.FunctionName, TOOL_BUSCAR_SCHEMA) then
    Result := ToolBuscarTabelasOuColunas(AToolCall.ArgumentsJSON, AOnStepLog)
  else if SameText(AToolCall.FunctionName, TOOL_ESTRUTURA_TABS) then
    Result := ToolObterEstruturaTabelas(AToolCall.ArgumentsJSON, AOnStepLog)
  else if SameText(AToolCall.FunctionName, TOOL_EXECUTAR_SELECT) then
    Result := ToolExecutarSelect(AToolCall.ArgumentsJSON, AOnStepLog)
  else
    Result := Format('{"ok":false,"erro":"Ferramenta desconhecida: %s"}',
      [AToolCall.FunctionName]);
end;

function TTokensTokenFirebirdAIAgent.Ask(const AQuestion: string;
  AStreamFinalAnswer: Boolean; const AOnChunk: TTokensTokenLLMStreamChunkProc;
  const AOnStepLog: TTokensTokenFBAgentLogProc;
  const AShouldCancel: TFunc<Boolean>): TTokensTokenLLMResponse;
var
  LStepResp: TTokensTokenLLMResponse;
  LTotalUsage: TTokensTokenLLMUsage;
  LIteration, LEffMaxIter, LTCIdx, I, LHistoryStartCount: Integer;
  LTC: TTokensTokenLLMToolCall;
  LToolOutput, LBudgetHint, LBaseSysPrompt, LArtCodes, LSysSummary, LThinkDetails: string;
  LDummyAbort, LToolIsErr: Boolean;
  LThinkingBuilder: TStringBuilder;
  LToolSw, LTotalSw: TStopwatch;
  LOutVal: TJSONValue;
  LOutObj: TJSONObject;
begin
  Result := Default(TTokensTokenLLMResponse);
  LTotalUsage := Default(TTokensTokenLLMUsage);
  LTotalSw := TStopwatch.StartNew;
  LHistoryStartCount := Length(FLLM.GetHistory);
  FCurrentTurnQueries.Clear;

  try
    EnsureConnected;
    LoadTableCacheIfNeeded;
    RegisterFirebirdTools;
    FLLM.SystemPrompt := BuildSystemPrompt;
    FLLM.AddUserMessage(AQuestion);

    if Assigned(FOnDebugLog) then
    begin
      LArtCodes := '';
      for I := 0 to FArticles.Count - 1 do
      begin
        if LArtCodes <> '' then
          LArtCodes := LArtCodes + ', ';
        LArtCodes := LArtCodes + FArticles[I].Code;
      end;
      if LArtCodes = '' then
        LArtCodes := '(nenhum)';

      LSysSummary := Format(
        'Modelo: %s | Motor: %s | Banco: %s/%s:%s' + sLineBreak +
        'VendorLib: %s' + sLineBreak +
        'Objetos no schema: %d tabelas, %d views, %d procedures' + sLineBreak +
        'PromptSystem extra: %d chars | Artigos carregados (%d): %s' + sLineBreak +
        'Histórico na sessão: %d mensagem(ns) | SystemPrompt total: %d chars',
        [FLLM.Model,
         GetEngineLabel,
         FConnection.Params.Values['Server'],
         FConnection.Params.Values['Port'],
         FConnection.Params.Values['Database'],
         IfThen(FResolvedVendorLib <> '', FResolvedVendorLib, '(padrão do sistema)'),
         FCachedTableNames.Count, FCachedViewNames.Count, FCachedAllProcs.Count,
         FExtraBusinessRules.Trim.Length, FArticles.Count, LArtCodes,
         Length(FLLM.GetHistory), FLLM.SystemPrompt.Length]);
      EmitDebug(adkSystem, 'Iniciando agente ' + GetEngineLabel + ' + LLM', LSysSummary);
    end;

    LThinkingBuilder := TStringBuilder.Create;
    try
      if FMaxToolIterations > 0 then
        LEffMaxIter := FMaxToolIterations
      else
        LEffMaxIter := TOKENSTOKEN_FB_DEFAULT_MAX_TOOL_ITERATIONS;

      for LIteration := 1 to LEffMaxIter do
      begin
        if Assigned(AShouldCancel) and AShouldCancel() then
        begin
          Result.Aborted := True;
          FCurrentTurnQueries.Clear;
          SyncInspectedTablesFromSessionSchemas;
          FLLM.TruncateHistoryToCount(LHistoryStartCount);
          EmitDebug(adkSystem, Format('Iteração #%d cancelada pelo usuário', [LIteration]));
          Exit;
        end;

        EmitDebug(adkSystem,
          Format('Iteração #%d/%d -> enviando requisição ao LLM (%s)...',
            [LIteration, LEffMaxIter, FLLM.Model]));

        LStepResp := FLLM.ContinueChat(AStreamFinalAnswer, AOnChunk);
        Inc(LTotalUsage.PromptTokens, LStepResp.Usage.PromptTokens);
        Inc(LTotalUsage.CompletionTokens, LStepResp.Usage.CompletionTokens);
        Inc(LTotalUsage.TotalTokens, LStepResp.Usage.TotalTokens);

        if LStepResp.ReasoningContent.Trim <> '' then
        begin
          if LThinkingBuilder.Length > 0 then
            LThinkingBuilder.AppendLine.AppendLine;
          LThinkingBuilder.Append(LStepResp.ReasoningContent.Trim);

          if Assigned(FOnDebugLog) then
          begin
            LThinkDetails := LStepResp.ReasoningContent.Trim + sLineBreak +
              Format('[Tokens da etapa: prompt=%d, completion=%d, total=%d]',
                [LStepResp.Usage.PromptTokens, LStepResp.Usage.CompletionTokens,
                 LStepResp.Usage.TotalTokens]);
            EmitDebug(adkThinking,
              Format('Pensamento / Reasoning (Iteração #%d)', [LIteration]),
              LThinkDetails);
          end;
        end;

        if LStepResp.Aborted or (Assigned(AShouldCancel) and AShouldCancel()) then
        begin
          Result := LStepResp;
          Result.ReasoningContent := LThinkingBuilder.ToString;
          Result.Aborted := True;
          Result.Usage := LTotalUsage;
          FCurrentTurnQueries.Clear;
          SyncInspectedTablesFromSessionSchemas;
          FLLM.TruncateHistoryToCount(LHistoryStartCount);
          EmitDebug(adkSystem, 'Execução interrompida pelo usuário.');
          Exit;
        end;

        if not LStepResp.HasToolCalls then
        begin
          Result := LStepResp;
          Result.ReasoningContent := LThinkingBuilder.ToString;
          Result.Usage := LTotalUsage;
          // Compacta o turno no histórico: mantém apenas Pergunta + Resposta Final,
          // descartando os JSONs pesados de ToolCalls/ToolResults já processados,
          // mas preservando no estado da sessão o último SQL e as estruturas enxutas inspecionadas.
          FLLM.ReplaceHistoryRangeWithTurn(LHistoryStartCount, AQuestion, Result.Content);
          if FCurrentTurnQueries.Count > 0 then
          begin
            FLastTurnQueries.Clear;
            FLastTurnQueries.AddRange(FCurrentTurnQueries);
            FCurrentTurnQueries.Clear;
          end;
          SyncInspectedTablesFromSessionSchemas;
          LTotalSw.Stop;
          EmitDebug(adkSystem,
            Format('Resposta final concluída em %d ms (Iteração #%d)',
              [LTotalSw.ElapsedMilliseconds, LIteration]),
            Format('FinishReason: %s | Tokens acumulados: prompt=%d, completion=%d, total=%d | Histórico compacto: %d msg(ns)',
              [LStepResp.FinishReason, LTotalUsage.PromptTokens,
               LTotalUsage.CompletionTokens, LTotalUsage.TotalTokens,
               Length(FLLM.GetHistory)]));
          Exit;
        end;

        if LStepResp.Content.Trim <> '' then
        begin
          if LThinkingBuilder.Length > 0 then
            LThinkingBuilder.AppendLine.AppendLine;
          LThinkingBuilder.Append(LStepResp.Content.Trim);

          EmitDebug(adkThinking,
            Format('Nota intermediária do modelo antes das tools (Iteração #%d)', [LIteration]),
            LStepResp.Content.Trim);
        end;

        // Separa visualmente o pensamento intermediário da próxima etapa no streaming
        if AStreamFinalAnswer and (LStepResp.Content.Trim <> '') and Assigned(AOnChunk) then
        begin
          LDummyAbort := False;
          AOnChunk(sLineBreak + sLineBreak, LDummyAbort);
        end;

        for LTCIdx := 0 to High(LStepResp.ToolCalls) do
        begin
          LTC := LStepResp.ToolCalls[LTCIdx];
          if Assigned(AShouldCancel) and AShouldCancel() then
          begin
            Result := LStepResp;
            Result.ReasoningContent := LThinkingBuilder.ToString;
            Result.Aborted := True;
            Result.Usage := LTotalUsage;
            FCurrentTurnQueries.Clear;
            SyncInspectedTablesFromSessionSchemas;
            FLLM.TruncateHistoryToCount(LHistoryStartCount);
            EmitDebug(adkSystem, 'Execução interrompida antes de chamar tool.');
            Exit;
          end;

          if Assigned(FOnDebugLog) then
            EmitDebug(adkToolCall,
              Format('Tool Call -> %s [id=%s]', [LTC.FunctionName, LTC.Id]),
              FormatDebugJSON(LTC.ArgumentsJSON, 4000));

          LToolSw := TStopwatch.StartNew;
          LToolOutput := ExecuteToolCall(LTC, AOnStepLog);
          LToolSw.Stop;

          // Sinaliza orçamento restante nas últimas iterações para evitar corte abrupto em análises longas (ex.: DRE)
          LBudgetHint := '';
          if LTCIdx = High(LStepResp.ToolCalls) then
          begin
            if (LEffMaxIter >= 5) and (LIteration = LEffMaxIter - 2) then
              LBudgetHint := Format(
                'ATENÇÃO: Restam apenas 2 iterações de ferramentas após esta (etapa %d/%d). ' +
                'Priorize concluir qualquer leitura de estrutura pendente agora e agrupe os SELECTs finais em paralelo.',
                [LIteration, LEffMaxIter])
            else if (LEffMaxIter >= 3) and (LIteration = LEffMaxIter - 1) then
              LBudgetHint := Format(
                'ATENÇÃO: Resta apenas 1 iteração de ferramentas após esta (etapa %d/%d). ' +
                'Se ainda faltar alguma consulta SQL indispensável, agrupe TODOS os SELECTs finais em paralelo ' +
                'na próxima resposta; caso os dados acima já sejam suficientes, responda diretamente ao usuário.',
                [LIteration, LEffMaxIter])
            else if LIteration = LEffMaxIter then
              LBudgetHint := Format(
                'LIMITE DE %d ITERAÇÕES DE FERRAMENTAS ATINGIDO: Nenhuma nova ferramenta estará disponível agora. ' +
                'Elabore a resposta final usando ESTRITAMENTE os dados reais já retornados até aqui. ' +
                'NUNCA invente, estime nem suponha valores de consultas que falharam ou não foram executadas; ' +
                'se algum cruzamento secundário ficou pendente, apresente os dados já apurados e informe de forma objetiva o que faltou consultar.',
                [LEffMaxIter]);
          end;

          if LBudgetHint <> '' then
          begin
            LOutVal := TJSONObject.ParseJSONValue(LToolOutput);
            if LOutVal <> nil then
            try
              if LOutVal is TJSONObject then
              begin
                TJSONObject(LOutVal).AddPair('_aviso_orcamento_etapas', LBudgetHint);
                LToolOutput := LOutVal.ToJSON;
              end
              else
                LToolOutput := LToolOutput + sLineBreak + LBudgetHint;
            finally
              LOutVal.Free;
            end
            else
              LToolOutput := LToolOutput + sLineBreak + LBudgetHint;
          end;

          if Assigned(FOnDebugLog) then
          begin
            LToolIsErr := False;
            LOutVal := TJSONObject.ParseJSONValue(LToolOutput);
            if LOutVal <> nil then
            try
              if LOutVal is TJSONObject then
              begin
                LOutObj := TJSONObject(LOutVal);
                if (LOutObj.GetValue('ok') is TJSONFalse) or
                   (LOutObj.GetValue('erro_firebird') <> nil) or
                   (LOutObj.GetValue('erro') <> nil) then
                  LToolIsErr := True;
              end;
            finally
              LOutVal.Free;
            end;

            if LToolIsErr then
              EmitDebug(adkToolError,
                Format('ERRO na Tool <- %s (%d ms)',
                  [LTC.FunctionName, LToolSw.ElapsedMilliseconds]),
                FormatDebugJSON(LToolOutput, 4000))
            else
              EmitDebug(adkToolResult,
                Format('Tool OK <- %s (%d ms)',
                  [LTC.FunctionName, LToolSw.ElapsedMilliseconds]),
                FormatDebugJSON(LToolOutput, 3500));
          end;

          FLLM.AddToolResult(LTC.Id, LTC.FunctionName, LToolOutput);
        end;
      end;

      // Caso tenha atingido o limite de iterações de ferramentas, solicita resposta final blindada sem tools
      EmitDebug(adkSystem,
        Format('Limite de %d iterações atingido — solicitando síntese final blindada sem tools.',
          [LEffMaxIter]));
      if Assigned(AOnStepLog) then
        AOnStepLog('Consolidando resposta final com os dados já apurados...');

      LBaseSysPrompt := FLLM.SystemPrompt;
      FLLM.ClearTools;
      try
        FLLM.SystemPrompt := LBaseSysPrompt + sLineBreak + sLineBreak +
          '====================================================================' + sLineBreak +
          'DIRETRIZ OBRIGATÓRIA DE SÍNTESE FINAL (ORÇAMENTO DE ETAPAS CONCLUÍDO)' + sLineBreak +
          '====================================================================' + sLineBreak +
          '- O limite máximo de etapas de consulta ao banco nesta pergunta foi atingido e novas ferramentas estão desativadas.' + sLineBreak +
          '- Entregue agora a melhor resposta executiva possível utilizando ESTRITAMENTE os dados reais já obtidos nos resultados de ferramentas anteriores.' + sLineBreak +
          '- PROIBIDO inventar, estimar ou deduzir números, totais ou registros de consultas SQL que retornaram erro ou que não chegaram a ser executadas.' + sLineBreak +
          '- Se parte da solicitação do usuário não pôde ser consultada a tempo, apresente normalmente toda a parte já apurada e, ao final, informe em 1 frase amigável qual recorte específico pode ser pedido na próxima mensagem para complementar a análise.';

        LStepResp := FLLM.ContinueChat(AStreamFinalAnswer, AOnChunk);
        Inc(LTotalUsage.PromptTokens, LStepResp.Usage.PromptTokens);
        Inc(LTotalUsage.CompletionTokens, LStepResp.Usage.CompletionTokens);
        Inc(LTotalUsage.TotalTokens, LStepResp.Usage.TotalTokens);
        if LStepResp.ReasoningContent.Trim <> '' then
        begin
          if LThinkingBuilder.Length > 0 then
            LThinkingBuilder.AppendLine.AppendLine;
          LThinkingBuilder.Append(LStepResp.ReasoningContent.Trim);
          EmitDebug(adkThinking, 'Pensamento na síntese final', LStepResp.ReasoningContent.Trim);
        end;
        Result := LStepResp;
        Result.ReasoningContent := LThinkingBuilder.ToString;
        Result.Usage := LTotalUsage;
        FLLM.ReplaceHistoryRangeWithTurn(LHistoryStartCount, AQuestion, Result.Content);
        if FCurrentTurnQueries.Count > 0 then
        begin
          FLastTurnQueries.Clear;
          FLastTurnQueries.AddRange(FCurrentTurnQueries);
          FCurrentTurnQueries.Clear;
        end;
        SyncInspectedTablesFromSessionSchemas;
        LTotalSw.Stop;
        EmitDebug(adkSystem,
          Format('Síntese final concluída em %d ms | Tokens totais: %d | Histórico compacto: %d msg(ns)',
            [LTotalSw.ElapsedMilliseconds, LTotalUsage.TotalTokens, Length(FLLM.GetHistory)]));
      finally
        FLLM.SystemPrompt := LBaseSysPrompt;
        RegisterFirebirdTools;
      end;
    finally
      LThinkingBuilder.Free;
    end;
  except
    on E: ETokensTokenLLMException do
    begin
      FCurrentTurnQueries.Clear;
      SyncInspectedTablesFromSessionSchemas;
      FLLM.TruncateHistoryToCount(LHistoryStartCount);
      EmitDebug(adkError,
        Format('Exceção na API LLM (HTTP %d): %s', [E.StatusCode, E.Message]),
        FormatDebugJSON(E.RawResponse, 4000));
      raise;
    end;
    on E: Exception do
    begin
      FCurrentTurnQueries.Clear;
      SyncInspectedTablesFromSessionSchemas;
      FLLM.TruncateHistoryToCount(LHistoryStartCount);
      EmitDebug(adkError, 'Exceção durante execução do agente (' + E.ClassName + ')', E.Message);
      raise;
    end;
  end;
end;

initialization
  GFBDriverLock := TCriticalSection.Create;

finalization
  FreeAndNil(GFBDriverLink);
  FreeAndNil(GFBDriverLock);

end.
