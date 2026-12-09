unit uTokensTokenIntegraIA.HttpServer;

interface

uses
  Winapi.Windows,
  Winapi.ActiveX,
  System.SysUtils,
  System.Classes,
  System.Variants,
  System.Win.ComObj,
  System.IOUtils,
  System.SyncObjs,
  System.Diagnostics,
  System.Threading,
  System.Generics.Collections,
  System.JSON,
  System.NetEncoding,
  IdContext,
  IdCustomHTTPServer,
  IdHTTPServer,
  IdSocketHandle,
  IdGlobal,
  IdStack,
  uTokensTokenIntegraIA.LLM,
  uTokensTokenIntegraIA.Firebird;

const
  TOKENSTOKEN_DEFAULT_HTTP_PORT         = 8090;
  TOKENSTOKEN_DEFAULT_BIND_IP           = '0.0.0.0';
  TOKENSTOKEN_DEFAULT_MIRROR_FILENAME   = 'regras_empresa.json';
  TOKENSTOKEN_DEFAULT_SESSIONS_FILENAME = 'sessoes_ativas.json';
  TOKENSTOKEN_SESSION_MAX_MESSAGES      = 16;
  TOKENSTOKEN_SESSION_KEEP_RECENT       = 10;
  TOKENSTOKEN_MAX_ACTIVE_SESSIONS       = 100;
  TOKENSTOKEN_SESSION_IDLE_TTL_DAYS     = 2.0;

type
  TTokensTokenFirewallPortStatusKind = (
    fwsOpen,
    fwsFirewallDisabled,
    fwsRestrictedToExe,
    fwsBlockedByRule,
    fwsClosed,
    fwsCheckError
  );

  TTokensTokenFirewallPortCheckResult = record
    Port: Word;
    IsOpen: Boolean;
    StatusKind: TTokensTokenFirewallPortStatusKind;
    ActiveProfilesText: string;
    Summary: string;
    Details: string;
    MatchedPortRules: string;
    ExeRestrictedRules: string;
  end;

  TTokensTokenHttpRuntimeConfig = record
    LLMApiKey: string;
    LLMModel: string;
    LLMBaseURL: string;
    UseFirebird: Boolean;
    FirebirdConfig: TTokensTokenFirebirdConfig;
    MaxQueryRows: Integer;
    MaxFieldTextLength: Integer;
    ExtraBusinessRules: string;
    ServerAuthToken: string;
  end;

  TTokensTokenHttpExchangeInfo = record
    RemoteIP: string;
    SessionId: string;
    Prompt: string;
    Thinking: string;
    Answer: string;
    Model: string;
    PromptTokens: Integer;
    CompletionTokens: Integer;
    TotalTokens: Integer;
    DurationMs: Int64;
    Success: Boolean;
    ErrorMessage: string;
  end;

  TTokensTokenHttpRequestStartEvent = procedure(const ARemoteIP, APrompt: string) of object;
  TTokensTokenHttpRequestFinishEvent = procedure(const AInfo: TTokensTokenHttpExchangeInfo) of object;
  TTokensTokenHttpContextMirrorEvent = procedure(const ARemoteIP, APromptSystem: string;
    AArticleCount: Integer) of object;
  TTokensTokenHttpDebugEvent = procedure(const ARemoteIP: string;
    AKind: TTokensTokenFBAgentDebugKind; const ATitle, ADetails: string) of object;

  /// <summary>
  ///   Servidor HTTP REST embutido (Indy TIdHTTPServer) para expor o Agente IA + Firebird (2.5 a 5.0+)
  ///   na rede via IP e Porta (ex: POST http://IP:8090/api/prompt).
  ///   Usa streaming SSE internamente com o provedor LLM para evitar timeouts de 30s de proxy,
  ///   e também suporta modo assíncrono ("async": true + GET /api/job?job_id=...) para clientes com timeout curto.
  /// </summary>
  TTokensTokenIAHttpServer = class
  private
    type
      TSessionData = class
      public
        Messages: TArray<TTokensTokenLLMMessage>;
        AgentState: TTokensTokenAgentSessionState;
        DatabaseSignature: string;
        PromptSystem: string;
        Articles: TArray<TTokensTokenKnowledgeArticle>;
        LastAccessAt: TDateTime;
        SummaryVersion: Integer;
      end;

      TJobData = class
      public
        JobId: string;
        Status: string; // 'processing', 'completed', 'error'
        ResultInfo: TTokensTokenHttpExchangeInfo;
        CreatedAt: TDateTime;
      end;
  private
    FHttpServer: TIdHTTPServer;
    FLock: TCriticalSection;
    FSessions: TObjectDictionary<string, TSessionData>;
    FSessionOrder: TList<string>;
    FSessionsFilePath: string;
    FJobs: TObjectDictionary<string, TJobData>;
    FJobOrder: TList<string>;
    FActiveBgTasks: Integer;
    FConfig: TTokensTokenHttpRuntimeConfig;
    FMirroredPromptSystem: string;
    FMirroredArticles: TArray<TTokensTokenKnowledgeArticle>;
    FDefaultPromptSystem: string;
    FMirrorFilePath: string;
    FMirrorFileLastWriteUtc: TDateTime;
    FBindIP: string;
    FPort: Word;
    FLastFirewallCheck: TTokensTokenFirewallPortCheckResult;
    FLastFirewallCheckTick: UInt64;
    FCachedFBConfigSig: string;
    FCachedSchemaSig: string;
    FCachedFBVersion: string;
    FCachedFBProbeTick: UInt64;
    FClosing: Boolean;
    FOnRequestStart: TTokensTokenHttpRequestStartEvent;
    FOnRequestFinish: TTokensTokenHttpRequestFinishEvent;
    FOnContextMirrored: TTokensTokenHttpContextMirrorEvent;
    FOnDebugLog: TTokensTokenHttpDebugEvent;

    function GetActive: Boolean;
    function GetSnapshotConfig: TTokensTokenHttpRuntimeConfig;
    class function BuildFBConfigSignature(const ACfg: TTokensTokenFirebirdConfig): string; static;
    class function BuildFBSchemaSignature(const ACfg: TTokensTokenFirebirdConfig): string; static;
    function ResolveDetectedFirebirdVersion(const ACfg: TTokensTokenHttpRuntimeConfig): string;
    class function IsLocalLoopbackIP(const ARemoteIP: string): Boolean; static;
    class function AreArticlesEqual(
      const ALeft, ARight: TArray<TTokensTokenKnowledgeArticle>): Boolean; static;
    procedure LoadMirroredContextFromDisk;
    procedure ReloadMirroredContextFromDiskIfChanged;
    procedure SaveMirroredContextToDiskLocked(const ASourceIP: string);
    procedure UpdateMirroredContext(const ARemoteIP, APromptSystem: string;
      AHasPromptSystemField: Boolean;
      const AArticles: TArray<TTokensTokenKnowledgeArticle>;
      AHasArticlesField: Boolean);

    procedure TouchSessionOrderLocked(const AKey: string);
    procedure PruneSessionsLocked;
    procedure LoadSessionsFromDisk;
    procedure SaveSessionsToDiskLocked;
    procedure TriggerBackgroundSummaryRefinement(const ASessionKey, APreviousSummary: string;
      const AFoldedOldMessages: TArray<TTokensTokenLLMMessage>;
      AExpectedVersion: Integer; const ACfg: TTokensTokenHttpRuntimeConfig);

    procedure LoadSession(const ASessionId, ADbSchemaSig: string;
      out AMessages: TArray<TTokensTokenLLMMessage>;
      out AAgentState: TTokensTokenAgentSessionState;
      out APromptSystem: string;
      out AArticles: TArray<TTokensTokenKnowledgeArticle>;
      out AFoundSession: Boolean);
    procedure SaveSession(const ASessionId, ADbSchemaSig: string;
      const AMessages: TArray<TTokensTokenLLMMessage>;
      const AAgentState: TTokensTokenAgentSessionState;
      const APromptSystem: string;
      const AArticles: TArray<TTokensTokenKnowledgeArticle>;
      const ACfg: TTokensTokenHttpRuntimeConfig);
    procedure DeleteSession(const ASessionId: string);

    function CreateAsyncJob(const ARemoteIP, APrompt, ASessionId, AModel: string): string;
    procedure CompleteAsyncJob(const AJobId: string; const AInfo: TTokensTokenHttpExchangeInfo);
    function TryBuildJobStatusJSON(const AJobId: string; out AHttpCode: Integer): TJSONObject;

    function ExecutePromptInternal(const ACfg: TTokensTokenHttpRuntimeConfig;
      const ARemoteIP, APrompt, ASessionId, ACustomPromptSystem: string;
      const AArticles: TArray<TTokensTokenKnowledgeArticle>;
      AHasArticlesField: Boolean;
      const AClientHistory: TArray<TTokensTokenLLMMessage>): TTokensTokenHttpExchangeInfo;
    class function BuildSuccessJSON(const AInfo: TTokensTokenHttpExchangeInfo): TJSONObject; static;

    procedure HandleHttpCommand(AContext: TIdContext;
      ARequestInfo: TIdHTTPRequestInfo; AResponseInfo: TIdHTTPResponseInfo);
    procedure ApplyCorsHeaders(AResponseInfo: TIdHTTPResponseInfo);
    procedure WriteJSONResponse(AResponseInfo: TIdHTTPResponseInfo;
      AStatusCode: Integer; AJsonObj: TJSONObject);
    procedure WriteErrorJSON(AResponseInfo: TIdHTTPResponseInfo;
      AStatusCode: Integer; const AMessage: string);

    function CheckServerAuth(ARequestInfo: TIdHTTPRequestInfo;
      const AExpectedToken: string): Boolean;
    class function ReadRequestBodyUTF8(ARequestInfo: TIdHTTPRequestInfo): string; static;
    class function ExtractQueryParam(const AQueryParams, AKey: string): string; static;
    class procedure ParsePromptRequest(ARequestInfo: TIdHTTPRequestInfo;
      out APrompt, ASessionId, APromptSystem: string;
      out AArticles: TArray<TTokensTokenKnowledgeArticle>;
      out AClientHistory: TArray<TTokensTokenLLMMessage>;
      out AHasPromptSystemField, AHasArticlesField, AClearSession, AAsyncMode: Boolean); static;
  public
    constructor Create;
    destructor Destroy; override;

    procedure UpdateConfig(const AConfig: TTokensTokenHttpRuntimeConfig);
    procedure SetDetectedFirebirdVersion(const AVersion: string);
    procedure Start(APort: Word = 0; const ABindIP: string = '');
    procedure Stop;
    procedure ClearAllSessions;
    function EnsureDefaultMirrorFile(const ADefaultPromptSystem: string): Boolean;
    procedure GetMirroredContext(out APromptSystem: string;
      out AArticles: TArray<TTokensTokenKnowledgeArticle>);
    function HasMirroredContext: Boolean;

    class function GetLocalIPv4Addresses: TArray<string>; static;
    class function CheckInboundPortFirewall(APort: Word): TTokensTokenFirewallPortCheckResult; static;
    function GetFirewallStatus(AForceRefresh: Boolean = False): TTokensTokenFirewallPortCheckResult;
    function GetPrimaryEndpointURL: string;

    property Active: Boolean read GetActive;
    property BindIP: string read FBindIP write FBindIP;
    property Port: Word read FPort write FPort;
    property MirrorFilePath: string read FMirrorFilePath write FMirrorFilePath;
    property DefaultPromptSystem: string read FDefaultPromptSystem write FDefaultPromptSystem;
    property OnRequestStart: TTokensTokenHttpRequestStartEvent read FOnRequestStart write FOnRequestStart;
    property OnRequestFinish: TTokensTokenHttpRequestFinishEvent read FOnRequestFinish write FOnRequestFinish;
    property OnContextMirrored: TTokensTokenHttpContextMirrorEvent read FOnContextMirrored write FOnContextMirrored;
    property OnDebugLog: TTokensTokenHttpDebugEvent read FOnDebugLog write FOnDebugLog;
  end;

implementation

{ TTokensTokenIAHttpServer }

constructor TTokensTokenIAHttpServer.Create;
begin
  inherited Create;
  FLock := TCriticalSection.Create;
  FSessions := TObjectDictionary<string, TSessionData>.Create([doOwnsValues]);
  FSessionOrder := TList<string>.Create;
  FJobs := TObjectDictionary<string, TJobData>.Create([doOwnsValues]);
  FJobOrder := TList<string>.Create;
  FActiveBgTasks := 0;

  FBindIP := TOKENSTOKEN_DEFAULT_BIND_IP;
  FPort := TOKENSTOKEN_DEFAULT_HTTP_PORT;
  FLastFirewallCheck := Default(TTokensTokenFirewallPortCheckResult);
  FLastFirewallCheckTick := 0;
  FCachedFBConfigSig := '';
  FCachedSchemaSig := '';
  FCachedFBVersion := '';
  FCachedFBProbeTick := 0;
  FClosing := False;

  FConfig.LLMModel := TOKENSTOKEN_DEFAULT_MODEL;
  FConfig.LLMBaseURL := TOKENSTOKEN_DEFAULT_BASE_URL;
  FConfig.UseFirebird := True;
  FConfig.FirebirdConfig := TTokensTokenFirebirdConfig.CreateDefault;
  FConfig.MaxQueryRows := TOKENSTOKEN_FB_DEFAULT_MAX_QUERY_ROWS;
  FConfig.MaxFieldTextLength := TOKENSTOKEN_FB_DEFAULT_MAX_FIELD_TEXT_LEN;

  FMirrorFilePath := IncludeTrailingPathDelimiter(ExtractFilePath(ParamStr(0))) +
    TOKENSTOKEN_DEFAULT_MIRROR_FILENAME;
  FDefaultPromptSystem := '';
  FMirrorFileLastWriteUtc := 0;
  FSessionsFilePath := IncludeTrailingPathDelimiter(ExtractFilePath(ParamStr(0))) +
    TOKENSTOKEN_DEFAULT_SESSIONS_FILENAME;
  LoadMirroredContextFromDisk;
  LoadSessionsFromDisk;

  FHttpServer := TIdHTTPServer.Create(nil);
  FHttpServer.ParseParams := False;
  FHttpServer.KeepAlive := True;
  FHttpServer.ServerSoftware := 'TokensTokenIntegraIA/1.0';
  FHttpServer.OnCommandGet := HandleHttpCommand;
  FHttpServer.OnCommandOther := HandleHttpCommand;
end;

destructor TTokensTokenIAHttpServer.Destroy;
var
  LWaitStart: UInt64;
begin
  FClosing := True;
  Stop;
  LWaitStart := GetTickCount64;
  while (TInterlocked.CompareExchange(FActiveBgTasks, 0, 0) > 0) and
        ((GetTickCount64 - LWaitStart) < 15000) do
    Sleep(25);
  FHttpServer.Free;
  FJobOrder.Free;
  FJobs.Free;
  FSessionOrder.Free;
  FSessions.Free;
  FLock.Free;
  inherited;
end;

function TTokensTokenIAHttpServer.GetActive: Boolean;
begin
  Result := FHttpServer.Active;
end;

class function TTokensTokenIAHttpServer.BuildFBConfigSignature(
  const ACfg: TTokensTokenFirebirdConfig): string;
begin
  Result := TTokensTokenFirebirdAIAgent.DbDriverToCode(ACfg.Driver) + '|' +
            ACfg.Server.Trim.ToLower + '|' + IntToStr(ACfg.Port) + '|' +
            ACfg.Database.Trim.ToLower + '|' + ACfg.UserName.Trim.ToLower + '|' +
            ACfg.Password + '|' + ACfg.VendorLib.Trim.ToLower;
end;

class function TTokensTokenIAHttpServer.BuildFBSchemaSignature(
  const ACfg: TTokensTokenFirebirdConfig): string;
begin
  Result := TTokensTokenFirebirdAIAgent.DbDriverToCode(ACfg.Driver) + '|' +
            ACfg.Server.Trim.ToLower + '|' + IntToStr(ACfg.Port) + '|' +
            ACfg.Database.Trim.ToLower;
end;

procedure TTokensTokenIAHttpServer.UpdateConfig(const AConfig: TTokensTokenHttpRuntimeConfig);
var
  LNewSig, LNewSchemaSig: string;
  LPurgedCount: Integer;
begin
  LNewSig := BuildFBConfigSignature(AConfig.FirebirdConfig);
  LNewSchemaSig := BuildFBSchemaSignature(AConfig.FirebirdConfig);
  LPurgedCount := 0;

  FLock.Enter;
  try
    if LNewSig <> FCachedFBConfigSig then
    begin
      FCachedFBConfigSig := LNewSig;
      FCachedFBVersion := '';
      FCachedFBProbeTick := 0;
    end;

    // Se o motor de banco (Firebird <-> MySQL) ou o banco configurado mudou,
    // expurga todas as sessões e caches ativos para evitar conflito de tabelas/dialeto SQL!
    if (FCachedSchemaSig <> '') and (FCachedSchemaSig <> LNewSchemaSig) then
    begin
      LPurgedCount := FSessions.Count;
      FSessions.Clear;
      FSessionOrder.Clear;
      SaveSessionsToDiskLocked;
    end;
    FCachedSchemaSig := LNewSchemaSig;

    FConfig := AConfig;
  finally
    FLock.Leave;
  end;

  if (LPurgedCount > 0) and (not FClosing) and Assigned(FOnDebugLog) then
    FOnDebugLog('local', adkSystem,
      'Banco de dados alterado -> caches e sessões HTTP limpos automaticamente',
      Format('Sessões limpas: %d | Novo motor/banco: %s (%s)',
        [LPurgedCount,
         TTokensTokenFirebirdAIAgent.DbDriverToDisplayName(AConfig.FirebirdConfig.Driver),
         AConfig.FirebirdConfig.Database.Trim]));
end;

procedure TTokensTokenIAHttpServer.SetDetectedFirebirdVersion(const AVersion: string);
begin
  FLock.Enter;
  try
    FCachedFBConfigSig := BuildFBConfigSignature(FConfig.FirebirdConfig);
    FCachedFBVersion := AVersion.Trim;
    FCachedFBProbeTick := GetTickCount64;
  finally
    FLock.Leave;
  end;
end;

function TTokensTokenIAHttpServer.ResolveDetectedFirebirdVersion(
  const ACfg: TTokensTokenHttpRuntimeConfig): string;
const
  FB_PROBE_COOLDOWN_MS = 15000;
var
  LSig, LProbedVer, LProbedCharset: string;
  LNowTick: UInt64;
  LShouldProbe: Boolean;
begin
  Result := '';
  if (not ACfg.UseFirebird) or (ACfg.FirebirdConfig.Database.Trim = '') then
    Exit;

  LSig := BuildFBConfigSignature(ACfg.FirebirdConfig);
  LNowTick := GetTickCount64;
  LShouldProbe := False;

  FLock.Enter;
  try
    if LSig = FCachedFBConfigSig then
    begin
      if FCachedFBVersion <> '' then
        Exit(FCachedFBVersion);
      if (FCachedFBProbeTick = 0) or ((LNowTick - FCachedFBProbeTick) >= FB_PROBE_COOLDOWN_MS) then
      begin
        FCachedFBProbeTick := LNowTick;
        LShouldProbe := True;
      end;
    end
    else
    begin
      FCachedFBConfigSig := LSig;
      FCachedFBVersion := '';
      FCachedFBProbeTick := LNowTick;
      LShouldProbe := True;
    end;
  finally
    FLock.Leave;
  end;

  if LShouldProbe then
  begin
    if TTokensTokenFirebirdAIAgent.TryProbeServerVersion(ACfg.FirebirdConfig, LProbedVer, LProbedCharset) then
    begin
      FLock.Enter;
      try
        if FCachedFBConfigSig = LSig then
          FCachedFBVersion := LProbedVer;
      finally
        FLock.Leave;
      end;
      Result := LProbedVer;
    end;
  end;
end;

function TTokensTokenIAHttpServer.GetSnapshotConfig: TTokensTokenHttpRuntimeConfig;
begin
  FLock.Enter;
  try
    Result := FConfig;
  finally
    FLock.Leave;
  end;
end;

procedure TTokensTokenIAHttpServer.Start(APort: Word; const ABindIP: string);
var
  LBinding: TIdSocketHandle;
begin
  if FHttpServer.Active then
    FHttpServer.Active := False;

  if APort > 0 then
    FPort := APort;
  if ABindIP.Trim <> '' then
    FBindIP := ABindIP.Trim;
  if FBindIP = '' then
    FBindIP := TOKENSTOKEN_DEFAULT_BIND_IP;

  FLock.Enter;
  try
    FLastFirewallCheckTick := 0;
  finally
    FLock.Leave;
  end;

  FHttpServer.Bindings.Clear;
  LBinding := FHttpServer.Bindings.Add;
  LBinding.IPVersion := Id_IPv4;
  LBinding.IP := FBindIP;
  LBinding.Port := FPort;
  FHttpServer.DefaultPort := FPort;
  FHttpServer.Active := True;
end;

procedure TTokensTokenIAHttpServer.Stop;
begin
  if FHttpServer.Active then
    FHttpServer.Active := False;
end;

procedure TTokensTokenIAHttpServer.ClearAllSessions;
begin
  FLock.Enter;
  try
    FSessions.Clear;
    FSessionOrder.Clear;
    SaveSessionsToDiskLocked;
  finally
    FLock.Leave;
  end;
end;

class function TTokensTokenIAHttpServer.IsLocalLoopbackIP(const ARemoteIP: string): Boolean;
var
  LIP: string;
begin
  LIP := ARemoteIP.Trim.ToLower;
  Result := (LIP = '127.0.0.1') or (LIP = '::1') or (LIP = 'localhost') or
            (LIP = '::ffff:127.0.0.1') or LIP.StartsWith('127.');
end;

class function TTokensTokenIAHttpServer.AreArticlesEqual(
  const ALeft, ARight: TArray<TTokensTokenKnowledgeArticle>): Boolean;
var
  I: Integer;
begin
  if Length(ALeft) <> Length(ARight) then
    Exit(False);

  for I := 0 to High(ALeft) do
  begin
    if (ALeft[I].Code <> ARight[I].Code) or
       (ALeft[I].Title <> ARight[I].Title) or
       (ALeft[I].Summary <> ARight[I].Summary) or
       (ALeft[I].LinkedTables <> ARight[I].LinkedTables) or
       (ALeft[I].Content <> ARight[I].Content) then
      Exit(False);
  end;

  Result := True;
end;

procedure TTokensTokenIAHttpServer.LoadMirroredContextFromDisk;
var
  LRaw: string;
  LVal, LFieldVal, LArtsVal, LArtItemVal: TJSONValue;
  LObj, LArtObj: TJSONObject;
  LArtsArr: TJSONArray;
  LArtList: TList<TTokensTokenKnowledgeArticle>;
  LArtRec: TTokensTokenKnowledgeArticle;
  I: Integer;

  function TryReadStr(ASrc: TJSONObject; const AKey: string): string;
  begin
    Result := '';
    if ASrc = nil then
      Exit;
    LFieldVal := ASrc.GetValue(AKey);
    if (LFieldVal <> nil) and not (LFieldVal is TJSONNull) then
      Result := LFieldVal.Value;
  end;

begin
  FLock.Enter;
  try
    FMirroredPromptSystem := '';
    SetLength(FMirroredArticles, 0);

    if (FMirrorFilePath.Trim = '') or (not TFile.Exists(FMirrorFilePath)) then
    begin
      FMirrorFileLastWriteUtc := 0;
      Exit;
    end;

    try
      FMirrorFileLastWriteUtc := TFile.GetLastWriteTimeUtc(FMirrorFilePath);
      LRaw := TFile.ReadAllText(FMirrorFilePath, TEncoding.UTF8).Trim;
      if LRaw = '' then
        Exit;

      LVal := TJSONObject.ParseJSONValue(LRaw);
      if LVal = nil then
        Exit;
      try
        if not (LVal is TJSONObject) then
          Exit;

        LObj := TJSONObject(LVal);
        FMirroredPromptSystem := TryReadStr(LObj, 'promptsystem').Trim;

        LArtsVal := LObj.GetValue('artigos');
        if (LArtsVal <> nil) and (LArtsVal is TJSONArray) then
        begin
          LArtsArr := TJSONArray(LArtsVal);
          LArtList := TList<TTokensTokenKnowledgeArticle>.Create;
          try
            for I := 0 to LArtsArr.Count - 1 do
            begin
              LArtItemVal := LArtsArr.Items[I];
              if LArtItemVal is TJSONObject then
              begin
                LArtObj := TJSONObject(LArtItemVal);
                LArtRec.Code := TryReadStr(LArtObj, 'codigo').Trim.ToUpper;
                LArtRec.Title := TryReadStr(LArtObj, 'titulo').Trim;
                if LArtRec.Title = '' then
                  LArtRec.Title := LArtRec.Code;
                LArtRec.Summary := TryReadStr(LArtObj, 'resumo').Trim;
                LArtRec.LinkedTables := TryReadStr(LArtObj, 'tabelas_vinculadas').Trim.ToUpper;
                LArtRec.Content := TryReadStr(LArtObj, 'conteudo').Trim;
                if (LArtRec.Code <> '') and (LArtRec.Content <> '') then
                  LArtList.Add(LArtRec);
              end;
            end;
            FMirroredArticles := LArtList.ToArray;
          finally
            LArtList.Free;
          end;
        end;
      finally
        LVal.Free;
      end;
    except
      // Ignora arquivo corrompido ou inacessível sem travar a inicialização
    end;
  finally
    FLock.Leave;
  end;
end;

procedure TTokensTokenIAHttpServer.SaveMirroredContextToDiskLocked(const ASourceIP: string);
var
  LRoot, LArtObj: TJSONObject;
  LArtsArr: TJSONArray;
  I: Integer;
begin
  if FMirrorFilePath.Trim = '' then
    Exit;

  LRoot := TJSONObject.Create;
  try
    LRoot.AddPair('atualizado_em', FormatDateTime('yyyy-mm-dd hh:nn:ss', Now));
    if ASourceIP.Trim <> '' then
      LRoot.AddPair('origem_ip', ASourceIP.Trim);
    LRoot.AddPair('promptsystem', FMirroredPromptSystem);

    LArtsArr := TJSONArray.Create;
    LRoot.AddPair('artigos', LArtsArr);
    for I := 0 to High(FMirroredArticles) do
    begin
      LArtObj := TJSONObject.Create;
      LArtObj.AddPair('codigo', FMirroredArticles[I].Code);
      LArtObj.AddPair('titulo', FMirroredArticles[I].Title);
      LArtObj.AddPair('resumo', FMirroredArticles[I].Summary);
      LArtObj.AddPair('tabelas_vinculadas', FMirroredArticles[I].LinkedTables);
      LArtObj.AddPair('conteudo', FMirroredArticles[I].Content);
      LArtsArr.AddElement(LArtObj);
    end;

    try
      TFile.WriteAllText(FMirrorFilePath, LRoot.Format(2), TEncoding.UTF8);
      FMirrorFileLastWriteUtc := TFile.GetLastWriteTimeUtc(FMirrorFilePath);
    except
      // Ignora erro de gravação em disco para não interromper requisições HTTP
    end;
  finally
    LRoot.Free;
  end;
end;

function TTokensTokenIAHttpServer.EnsureDefaultMirrorFile(
  const ADefaultPromptSystem: string): Boolean;
begin
  Result := False;
  FLock.Enter;
  try
    FDefaultPromptSystem := ADefaultPromptSystem.Trim;
    if (FMirrorFilePath.Trim <> '') and (not TFile.Exists(FMirrorFilePath)) and
       (FDefaultPromptSystem <> '') then
    begin
      FMirroredPromptSystem := FDefaultPromptSystem;
      SetLength(FMirroredArticles, 0);
      SaveMirroredContextToDiskLocked('local-default');
      Result := TFile.Exists(FMirrorFilePath);
    end;
  finally
    FLock.Leave;
  end;
end;

procedure TTokensTokenIAHttpServer.ReloadMirroredContextFromDiskIfChanged;
var
  LDiskWriteUtc: TDateTime;
  LNeedReload: Boolean;
begin
  if FMirrorFilePath.Trim = '' then
    Exit;

  LNeedReload := False;
  FLock.Enter;
  try
    if TFile.Exists(FMirrorFilePath) then
    begin
      try
        LDiskWriteUtc := TFile.GetLastWriteTimeUtc(FMirrorFilePath);
        if LDiskWriteUtc <> FMirrorFileLastWriteUtc then
          LNeedReload := True;
      except
        LNeedReload := False;
      end;
    end
    else if FDefaultPromptSystem <> '' then
    begin
      FMirroredPromptSystem := FDefaultPromptSystem;
      SetLength(FMirroredArticles, 0);
      SaveMirroredContextToDiskLocked('local-default');
    end;
  finally
    FLock.Leave;
  end;

  if LNeedReload then
    LoadMirroredContextFromDisk;
end;

procedure TTokensTokenIAHttpServer.UpdateMirroredContext(
  const ARemoteIP, APromptSystem: string; AHasPromptSystemField: Boolean;
  const AArticles: TArray<TTokensTokenKnowledgeArticle>; AHasArticlesField: Boolean);
var
  LCleanPrompt, LNotifyPrompt: string;
  LChanged: Boolean;
  LNotifyCount: Integer;
begin
  // Requisições vindas do navegador local (localhost / 127.0.0.1 / ::1) NUNCA devem
  // sobrescrever ou limpar o arquivo regras_empresa.json existente.
  if IsLocalLoopbackIP(ARemoteIP) then
  begin
    ReloadMirroredContextFromDiskIfChanged;
    Exit;
  end;

  if (not AHasPromptSystemField) and (not AHasArticlesField) then
    Exit;

  LCleanPrompt := APromptSystem.Trim;
  LChanged := False;
  LNotifyCount := 0;
  LNotifyPrompt := '';

  FLock.Enter;
  try
    if AHasPromptSystemField and (FMirroredPromptSystem <> LCleanPrompt) then
    begin
      FMirroredPromptSystem := LCleanPrompt;
      LChanged := True;
    end;

    if AHasArticlesField and (not AreArticlesEqual(FMirroredArticles, AArticles)) then
    begin
      FMirroredArticles := Copy(AArticles, 0, Length(AArticles));
      LChanged := True;
    end;

    if (not LChanged) and (FMirrorFilePath.Trim <> '') and
       (not TFile.Exists(FMirrorFilePath)) and
       ((FMirroredPromptSystem <> '') or (Length(FMirroredArticles) > 0)) then
      LChanged := True;

    if LChanged then
    begin
      SaveMirroredContextToDiskLocked(ARemoteIP);
      LNotifyPrompt := FMirroredPromptSystem;
      LNotifyCount := Length(FMirroredArticles);
    end;
  finally
    FLock.Leave;
  end;

  if LChanged and (not FClosing) and Assigned(FOnContextMirrored) then
    FOnContextMirrored(ARemoteIP, LNotifyPrompt, LNotifyCount);
end;

procedure TTokensTokenIAHttpServer.GetMirroredContext(out APromptSystem: string;
  out AArticles: TArray<TTokensTokenKnowledgeArticle>);
begin
  ReloadMirroredContextFromDiskIfChanged;
  FLock.Enter;
  try
    APromptSystem := FMirroredPromptSystem;
    AArticles := Copy(FMirroredArticles, 0, Length(FMirroredArticles));
  finally
    FLock.Leave;
  end;
end;

function TTokensTokenIAHttpServer.HasMirroredContext: Boolean;
begin
  ReloadMirroredContextFromDiskIfChanged;
  FLock.Enter;
  try
    Result := (FMirroredPromptSystem <> '') or (Length(FMirroredArticles) > 0);
  finally
    FLock.Leave;
  end;
end;

procedure TTokensTokenIAHttpServer.TouchSessionOrderLocked(const AKey: string);
var
  LIdx: Integer;
begin
  LIdx := FSessionOrder.IndexOf(AKey);
  if LIdx >= 0 then
    FSessionOrder.Delete(LIdx);
  FSessionOrder.Add(AKey);
end;

procedure TTokensTokenIAHttpServer.PruneSessionsLocked;
var
  I: Integer;
  LKey: string;
  LData: TSessionData;
  LNow: TDateTime;
begin
  LNow := Now;
  for I := FSessionOrder.Count - 1 downto 0 do
  begin
    LKey := FSessionOrder[I];
    if not FSessions.TryGetValue(LKey, LData) then
    begin
      FSessionOrder.Delete(I);
      Continue;
    end;

    if (LData.LastAccessAt > 0) and ((LNow - LData.LastAccessAt) > TOKENSTOKEN_SESSION_IDLE_TTL_DAYS) then
    begin
      FSessionOrder.Delete(I);
      FSessions.Remove(LKey);
    end;
  end;

  while FSessionOrder.Count > TOKENSTOKEN_MAX_ACTIVE_SESSIONS do
  begin
    LKey := FSessionOrder[0];
    FSessionOrder.Delete(0);
    FSessions.Remove(LKey);
  end;
end;

procedure TTokensTokenIAHttpServer.SaveSessionsToDiskLocked;
var
  LRoot, LSessionObj, LMsgObj, LSchemaObj, LQryObj: TJSONObject;
  LSessionsArr, LMsgsArr, LCodesArr, LSchemasArr, LQueriesArr: TJSONArray;
  I, J: Integer;
  LKey: string;
  LData: TSessionData;
  LFmt: TFormatSettings;
begin
  if FSessionsFilePath.Trim = '' then
    Exit;

  LFmt := TFormatSettings.Invariant;
  LRoot := TJSONObject.Create;
  try
    LRoot.AddPair('atualizado_em', FormatDateTime('yyyy-mm-dd hh:nn:ss', Now));
    LSessionsArr := TJSONArray.Create;
    LRoot.AddPair('sessoes', LSessionsArr);

    for I := 0 to FSessionOrder.Count - 1 do
    begin
      LKey := FSessionOrder[I];
      if not FSessions.TryGetValue(LKey, LData) then
        Continue;

      LSessionObj := TJSONObject.Create;
      LSessionsArr.AddElement(LSessionObj);
      LSessionObj.AddPair('session_id', LKey);
      LSessionObj.AddPair('ultimo_acesso', FloatToStr(LData.LastAccessAt, LFmt));
      LSessionObj.AddPair('db_sig', LData.DatabaseSignature);
      LSessionObj.AddPair('resumo', LData.AgentState.ConversationSummary);

      LCodesArr := TJSONArray.Create;
      LSessionObj.AddPair('artigos_ativos', LCodesArr);
      for J := 0 to High(LData.AgentState.ActiveArticleCodes) do
        LCodesArr.Add(LData.AgentState.ActiveArticleCodes[J]);

      LSchemasArr := TJSONArray.Create;
      LSessionObj.AddPair('schemas_cache', LSchemasArr);
      for J := 0 to High(LData.AgentState.CachedSchemas) do
      begin
        LSchemaObj := TJSONObject.Create;
        LSchemaObj.AddPair('objeto', LData.AgentState.CachedSchemas[J].ObjectName);
        LSchemaObj.AddPair('tipo', LData.AgentState.CachedSchemas[J].ObjectKind);
        LSchemaObj.AddPair('assinatura', LData.AgentState.CachedSchemas[J].CompactSignature);
        LSchemasArr.AddElement(LSchemaObj);
      end;

      LQueriesArr := TJSONArray.Create;
      LSessionObj.AddPair('ultimas_queries', LQueriesArr);
      for J := 0 to High(LData.AgentState.LastQueries) do
      begin
        LQryObj := TJSONObject.Create;
        LQryObj.AddPair('sql', LData.AgentState.LastQueries[J].SQL);
        LQryObj.AddPair('motivo', LData.AgentState.LastQueries[J].Purpose);
        LQryObj.AddPair('colunas', LData.AgentState.LastQueries[J].ColumnsList);
        LQryObj.AddPair('linhas', TJSONNumber.Create(LData.AgentState.LastQueries[J].RowsReturned));
        LQryObj.AddPair('limite', TJSONNumber.Create(LData.AgentState.LastQueries[J].MaxRowsLimit));
        LQryObj.AddPair('houve_quebra', TJSONBool.Create(LData.AgentState.LastQueries[J].HasMoreRows));
        LQueriesArr.AddElement(LQryObj);
      end;

      LMsgsArr := TJSONArray.Create;
      LSessionObj.AddPair('mensagens', LMsgsArr);
      for J := 0 to High(LData.Messages) do
      begin
        if LData.Messages[J].Role in [lrUser, lrAssistant] then
        begin
          LMsgObj := TJSONObject.Create;
          if LData.Messages[J].Role = lrUser then
            LMsgObj.AddPair('role', 'user')
          else
            LMsgObj.AddPair('role', 'assistant');
          LMsgObj.AddPair('content', LData.Messages[J].Content);
          LMsgsArr.AddElement(LMsgObj);
        end;
      end;
    end;

    try
      TFile.WriteAllText(FSessionsFilePath, LRoot.ToJSON, TEncoding.UTF8);
    except
      // Ignora erro de gravação em disco para não afetar requisições HTTP
    end;
  finally
    LRoot.Free;
  end;
end;

procedure TTokensTokenIAHttpServer.LoadSessionsFromDisk;
var
  LRaw: string;
  LRootVal, LSessVal, LItemVal: TJSONValue;
  LRootObj, LSessObj, LSubObj: TJSONObject;
  LSessArr, LSubArr: TJSONArray;
  I, J: Integer;
  LKey, LRoleStr, LContentStr: string;
  LData: TSessionData;
  LMsgList: TList<TTokensTokenLLMMessage>;
  LCodeList: TList<string>;
  LSchemaList: TList<TTokensTokenCachedTableSchema>;
  LSchemaRec: TTokensTokenCachedTableSchema;
  LQryList: TList<TTokensTokenExecutedQueryInfo>;
  LQryRec: TTokensTokenExecutedQueryInfo;
  LFmt: TFormatSettings;

  function ReadStr(AObj: TJSONObject; const AKey: string): string;
  var
    LV: TJSONValue;
  begin
    Result := '';
    if AObj = nil then
      Exit;
    LV := AObj.GetValue(AKey);
    if (LV <> nil) and not (LV is TJSONNull) then
      Result := LV.Value;
  end;

  function ReadInt(AObj: TJSONObject; const AKey: string; ADef: Integer = 0): Integer;
  var
    LV: TJSONValue;
  begin
    Result := ADef;
    if AObj = nil then
      Exit;
    LV := AObj.GetValue(AKey);
    if LV is TJSONNumber then
      Result := TJSONNumber(LV).AsInt
    else if (LV <> nil) and not (LV is TJSONNull) then
      Result := StrToIntDef(LV.Value, ADef);
  end;

  function ReadBool(AObj: TJSONObject; const AKey: string): Boolean;
  var
    LV: TJSONValue;
  begin
    Result := False;
    if AObj = nil then
      Exit;
    LV := AObj.GetValue(AKey);
    if LV is TJSONTrue then
      Result := True
    else if LV is TJSONBool then
      Result := TJSONBool(LV).AsBoolean;
  end;

  function ReadArr(AObj: TJSONObject; const AKey: string): TJSONArray;
  var
    LV: TJSONValue;
  begin
    Result := nil;
    if AObj = nil then
      Exit;
    LV := AObj.GetValue(AKey);
    if LV is TJSONArray then
      Result := TJSONArray(LV);
  end;

begin
  FLock.Enter;
  try
    FSessions.Clear;
    FSessionOrder.Clear;
    if (FSessionsFilePath.Trim = '') or (not TFile.Exists(FSessionsFilePath)) then
      Exit;

    LFmt := TFormatSettings.Invariant;
    try
      LRaw := TFile.ReadAllText(FSessionsFilePath, TEncoding.UTF8).Trim;
      if LRaw = '' then
        Exit;

      LRootVal := TJSONObject.ParseJSONValue(LRaw);
      if LRootVal = nil then
        Exit;
      try
        if not (LRootVal is TJSONObject) then
          Exit;
        LRootObj := TJSONObject(LRootVal);
        LSessVal := LRootObj.GetValue('sessoes');
        if not (LSessVal is TJSONArray) then
          Exit;

        LSessArr := TJSONArray(LSessVal);
        for I := 0 to LSessArr.Count - 1 do
        begin
          if not (LSessArr.Items[I] is TJSONObject) then
            Continue;
          LSessObj := TJSONObject(LSessArr.Items[I]);
          LKey := ReadStr(LSessObj, 'session_id').Trim.ToLower;
          if LKey = '' then
            Continue;

          LData := TSessionData.Create;
          LData.LastAccessAt := StrToFloatDef(ReadStr(LSessObj, 'ultimo_acesso'), Now, LFmt);
          LData.DatabaseSignature := ReadStr(LSessObj, 'db_sig');
          LData.AgentState.ConversationSummary := ReadStr(LSessObj, 'resumo');

          LSubArr := ReadArr(LSessObj, 'artigos_ativos');
          if LSubArr <> nil then
          begin
            LCodeList := TList<string>.Create;
            try
              for J := 0 to LSubArr.Count - 1 do
                if LSubArr.Items[J].Value.Trim <> '' then
                  LCodeList.Add(LSubArr.Items[J].Value.Trim.ToUpper);
              LData.AgentState.ActiveArticleCodes := LCodeList.ToArray;
            finally
              LCodeList.Free;
            end;
          end;

          LSubArr := ReadArr(LSessObj, 'schemas_cache');
          if LSubArr <> nil then
          begin
            LSchemaList := TList<TTokensTokenCachedTableSchema>.Create;
            try
              for J := 0 to LSubArr.Count - 1 do
              begin
                LItemVal := LSubArr.Items[J];
                if LItemVal is TJSONObject then
                begin
                  LSubObj := TJSONObject(LItemVal);
                  LSchemaRec.ObjectName := ReadStr(LSubObj, 'objeto').Trim.ToUpper;
                  LSchemaRec.ObjectKind := ReadStr(LSubObj, 'tipo').Trim.ToUpper;
                  LSchemaRec.CompactSignature := ReadStr(LSubObj, 'assinatura').Trim;
                  if (LSchemaRec.ObjectName <> '') and (LSchemaRec.CompactSignature <> '') then
                    LSchemaList.Add(LSchemaRec);
                end;
              end;
              LData.AgentState.CachedSchemas := LSchemaList.ToArray;
            finally
              LSchemaList.Free;
            end;
          end;

          LSubArr := ReadArr(LSessObj, 'ultimas_queries');
          if LSubArr <> nil then
          begin
            LQryList := TList<TTokensTokenExecutedQueryInfo>.Create;
            try
              for J := 0 to LSubArr.Count - 1 do
              begin
                LItemVal := LSubArr.Items[J];
                if LItemVal is TJSONObject then
                begin
                  LSubObj := TJSONObject(LItemVal);
                  LQryRec.SQL := ReadStr(LSubObj, 'sql').Trim;
                  LQryRec.Purpose := ReadStr(LSubObj, 'motivo').Trim;
                  LQryRec.ColumnsList := ReadStr(LSubObj, 'colunas').Trim;
                  LQryRec.RowsReturned := ReadInt(LSubObj, 'linhas', 0);
                  LQryRec.MaxRowsLimit := ReadInt(LSubObj, 'limite', 100);
                  LQryRec.HasMoreRows := ReadBool(LSubObj, 'houve_quebra');
                  if LQryRec.SQL <> '' then
                    LQryList.Add(LQryRec);
                end;
              end;
              LData.AgentState.LastQueries := LQryList.ToArray;
            finally
              LQryList.Free;
            end;
          end;

          LSubArr := ReadArr(LSessObj, 'mensagens');
          if LSubArr <> nil then
          begin
            LMsgList := TList<TTokensTokenLLMMessage>.Create;
            try
              for J := 0 to LSubArr.Count - 1 do
              begin
                LItemVal := LSubArr.Items[J];
                if LItemVal is TJSONObject then
                begin
                  LSubObj := TJSONObject(LItemVal);
                  LRoleStr := ReadStr(LSubObj, 'role').Trim.ToLower;
                  LContentStr := ReadStr(LSubObj, 'content');
                  if (LRoleStr = 'user') and (LContentStr.Trim <> '') then
                    LMsgList.Add(TTokensTokenLLMMessage.UserMsg(LContentStr))
                  else if (LRoleStr = 'assistant') and (LContentStr.Trim <> '') then
                    LMsgList.Add(TTokensTokenLLMMessage.AssistantMsg(LContentStr));
                end;
              end;
              LData.Messages := LMsgList.ToArray;
            finally
              LMsgList.Free;
            end;
          end;

          FSessions.AddOrSetValue(LKey, LData);
          TouchSessionOrderLocked(LKey);
        end;

        PruneSessionsLocked;
      finally
        LRootVal.Free;
      end;
    except
      // Ignora arquivo corrompido sem travar a inicialização do servidor
    end;
  finally
    FLock.Leave;
  end;
end;

procedure TTokensTokenIAHttpServer.TriggerBackgroundSummaryRefinement(
  const ASessionKey, APreviousSummary: string;
  const AFoldedOldMessages: TArray<TTokensTokenLLMMessage>;
  AExpectedVersion: Integer;
  const ACfg: TTokensTokenHttpRuntimeConfig);
var
  LCopiedOld: TArray<TTokensTokenLLMMessage>;
begin
  if FClosing or (ASessionKey.Trim = '') or (Length(AFoldedOldMessages) = 0) or
     (ACfg.LLMApiKey.Trim = '') then
    Exit;

  LCopiedOld := Copy(AFoldedOldMessages, 0, Length(AFoldedOldMessages));
  TInterlocked.Increment(FActiveBgTasks);
  TTask.Run(
    procedure
    var
      LSummarizer: TTokensTokenLLMClient;
      LRefined: string;
      LSession: TSessionData;
    begin
      try
        try
          if FClosing then
            Exit;

          LSummarizer := TTokensTokenLLMClient.Create(ACfg.LLMApiKey, ACfg.LLMModel, ACfg.LLMBaseURL);
          try
            LRefined := LSummarizer.SummarizeConversationTurns(APreviousSummary, LCopiedOld);
          finally
            LSummarizer.Free;
          end;

          if FClosing or (LRefined.Trim = '') then
            Exit;

          FLock.Enter;
          try
            if (not FClosing) and FSessions.TryGetValue(ASessionKey, LSession) and
               (LSession.SummaryVersion = AExpectedVersion) then
            begin
              LSession.AgentState.ConversationSummary := LRefined.Trim;
              SaveSessionsToDiskLocked;
            end;
          finally
            FLock.Leave;
          end;
        except
          // Mantém o resumo determinístico já gravado caso ocorra falha de rede
        end;
      finally
        TInterlocked.Decrement(FActiveBgTasks);
      end;
    end);
end;

procedure TTokensTokenIAHttpServer.LoadSession(const ASessionId, ADbSchemaSig: string;
  out AMessages: TArray<TTokensTokenLLMMessage>;
  out AAgentState: TTokensTokenAgentSessionState;
  out APromptSystem: string;
  out AArticles: TArray<TTokensTokenKnowledgeArticle>;
  out AFoundSession: Boolean);
var
  LKey: string;
  LData: TSessionData;
begin
  SetLength(AMessages, 0);
  AAgentState := Default(TTokensTokenAgentSessionState);
  SetLength(AArticles, 0);
  APromptSystem := '';
  AFoundSession := False;
  if ASessionId.Trim = '' then
    Exit;

  LKey := ASessionId.Trim.ToLower;
  FLock.Enter;
  try
    PruneSessionsLocked;
    if FSessions.TryGetValue(LKey, LData) then
    begin
      // Se a sessão salva em disco pertencer a outro banco ou a outro motor (Firebird vs MySQL),
      // descarta integralmente para evitar poluir o histórico com estruturas/SQL do outro banco.
      if (ADbSchemaSig <> '') and (LData.DatabaseSignature <> '') and
         (not SameText(LData.DatabaseSignature, ADbSchemaSig)) then
      begin
        FSessionOrder.Remove(LKey);
        FSessions.Remove(LKey);
        SaveSessionsToDiskLocked;
        Exit;
      end;

      AFoundSession := True;
      LData.LastAccessAt := Now;
      TouchSessionOrderLocked(LKey);
      AMessages := Copy(LData.Messages, 0, Length(LData.Messages));
      AAgentState.ConversationSummary := LData.AgentState.ConversationSummary;
      AAgentState.CachedSchemas := Copy(LData.AgentState.CachedSchemas, 0,
        Length(LData.AgentState.CachedSchemas));
      AAgentState.ActiveArticleCodes := Copy(LData.AgentState.ActiveArticleCodes, 0,
        Length(LData.AgentState.ActiveArticleCodes));
      AAgentState.LastQueries := Copy(LData.AgentState.LastQueries, 0,
        Length(LData.AgentState.LastQueries));
      APromptSystem := LData.PromptSystem;
      AArticles := Copy(LData.Articles, 0, Length(LData.Articles));
    end;
  finally
    FLock.Leave;
  end;
end;

procedure TTokensTokenIAHttpServer.SaveSession(const ASessionId, ADbSchemaSig: string;
  const AMessages: TArray<TTokensTokenLLMMessage>;
  const AAgentState: TTokensTokenAgentSessionState;
  const APromptSystem: string;
  const AArticles: TArray<TTokensTokenKnowledgeArticle>;
  const ACfg: TTokensTokenHttpRuntimeConfig);
var
  LKey, LPrevSummary, LWorkingSummary: string;
  LData: TSessionData;
  LWorkingMsgs, LFoldedOldMsgs: TArray<TTokensTokenLLMMessage>;
  LExpectedVer: Integer;
  LShouldRefineAsync: Boolean;
begin
  if ASessionId.Trim = '' then
    Exit;

  LKey := ASessionId.Trim.ToLower;
  LWorkingMsgs := Copy(AMessages, 0, Length(AMessages));
  LPrevSummary := AAgentState.ConversationSummary;
  LWorkingSummary := LPrevSummary;
  TTokensTokenLLMClient.FoldHistoryDeterministically(
    LWorkingMsgs,
    LWorkingSummary,
    LFoldedOldMsgs,
    TOKENSTOKEN_SESSION_MAX_MESSAGES,
    TOKENSTOKEN_SESSION_KEEP_RECENT
  );

  LExpectedVer := 0;
  LShouldRefineAsync := Length(LFoldedOldMsgs) > 0;

  FLock.Enter;
  try
    if not FSessions.TryGetValue(LKey, LData) then
    begin
      LData := TSessionData.Create;
      FSessions.Add(LKey, LData);
    end;
    LData.LastAccessAt := Now;
    LData.DatabaseSignature := ADbSchemaSig;
    LData.Messages := LWorkingMsgs;
    LData.AgentState.ConversationSummary := LWorkingSummary;
    LData.AgentState.CachedSchemas := Copy(AAgentState.CachedSchemas, 0,
      Length(AAgentState.CachedSchemas));
    LData.AgentState.ActiveArticleCodes := Copy(AAgentState.ActiveArticleCodes, 0,
      Length(AAgentState.ActiveArticleCodes));
    LData.AgentState.LastQueries := Copy(AAgentState.LastQueries, 0,
      Length(AAgentState.LastQueries));
    LData.PromptSystem := APromptSystem;
    LData.Articles := Copy(AArticles, 0, Length(AArticles));
    if LShouldRefineAsync then
    begin
      Inc(LData.SummaryVersion);
      LExpectedVer := LData.SummaryVersion;
    end;
    TouchSessionOrderLocked(LKey);
    PruneSessionsLocked;
    SaveSessionsToDiskLocked;
  finally
    FLock.Leave;
  end;

  if LShouldRefineAsync then
    TriggerBackgroundSummaryRefinement(LKey, LPrevSummary, LFoldedOldMsgs, LExpectedVer, ACfg);
end;

procedure TTokensTokenIAHttpServer.DeleteSession(const ASessionId: string);
var
  LKey: string;
  LIdx: Integer;
begin
  FLock.Enter;
  try
    if ASessionId.Trim = '' then
    begin
      FSessions.Clear;
      FSessionOrder.Clear;
    end
    else
    begin
      LKey := ASessionId.Trim.ToLower;
      LIdx := FSessionOrder.IndexOf(LKey);
      if LIdx >= 0 then
        FSessionOrder.Delete(LIdx);
      FSessions.Remove(LKey);
    end;
    SaveSessionsToDiskLocked;
  finally
    FLock.Leave;
  end;
end;

function TTokensTokenIAHttpServer.CreateAsyncJob(const ARemoteIP, APrompt, ASessionId,
  AModel: string): string;
var
  LJobId, LOldId: string;
  LJob: TJobData;
begin
  LJobId := TGUID.NewGuid.ToString.Replace('{', '').Replace('}', '').ToLower;
  FLock.Enter;
  try
    while FJobOrder.Count >= 200 do
    begin
      LOldId := FJobOrder[0];
      FJobOrder.Delete(0);
      FJobs.Remove(LOldId);
    end;

    LJob := TJobData.Create;
    LJob.JobId := LJobId;
    LJob.Status := 'processing';
    LJob.CreatedAt := Now;
    LJob.ResultInfo := Default(TTokensTokenHttpExchangeInfo);
    LJob.ResultInfo.RemoteIP := ARemoteIP;
    LJob.ResultInfo.Prompt := APrompt;
    LJob.ResultInfo.SessionId := ASessionId;
    LJob.ResultInfo.Model := AModel;

    FJobs.Add(LJobId, LJob);
    FJobOrder.Add(LJobId);
  finally
    FLock.Leave;
  end;
  Result := LJobId;
end;

procedure TTokensTokenIAHttpServer.CompleteAsyncJob(const AJobId: string;
  const AInfo: TTokensTokenHttpExchangeInfo);
var
  LJob: TJobData;
begin
  FLock.Enter;
  try
    if FJobs.TryGetValue(AJobId.ToLower, LJob) then
    begin
      LJob.ResultInfo := AInfo;
      if AInfo.Success then
        LJob.Status := 'completed'
      else
        LJob.Status := 'error';
    end;
  finally
    FLock.Leave;
  end;
end;

function TTokensTokenIAHttpServer.TryBuildJobStatusJSON(const AJobId: string;
  out AHttpCode: Integer): TJSONObject;
var
  LJob: TJobData;
  LStatus: string;
  LInfo: TTokensTokenHttpExchangeInfo;
begin
  Result := nil;
  AHttpCode := 404;
  if AJobId.Trim = '' then
    Exit;

  FLock.Enter;
  try
    if not FJobs.TryGetValue(AJobId.Trim.ToLower, LJob) then
      Exit;
    LStatus := LJob.Status;
    LInfo := LJob.ResultInfo;
  finally
    FLock.Leave;
  end;

  if LStatus = 'processing' then
  begin
    AHttpCode := 200;
    Result := TJSONObject.Create;
    Result.AddPair('ok', TJSONBool.Create(True));
    Result.AddPair('job_id', AJobId.Trim.ToLower);
    Result.AddPair('status', 'processing');
    Result.AddPair('prompt', LInfo.Prompt);
  end
  else if LStatus = 'completed' then
  begin
    AHttpCode := 200;
    Result := BuildSuccessJSON(LInfo);
    Result.AddPair('job_id', AJobId.Trim.ToLower);
    Result.AddPair('status', 'completed');
  end
  else
  begin
    AHttpCode := 500;
    Result := TJSONObject.Create;
    Result.AddPair('ok', TJSONBool.Create(False));
    Result.AddPair('job_id', AJobId.Trim.ToLower);
    Result.AddPair('status', 'error');
    Result.AddPair('erro', LInfo.ErrorMessage);
  end;
end;

class function TTokensTokenIAHttpServer.BuildSuccessJSON(
  const AInfo: TTokensTokenHttpExchangeInfo): TJSONObject;
var
  LTokensJson: TJSONObject;
begin
  Result := TJSONObject.Create;
  Result.AddPair('ok', TJSONBool.Create(True));
  Result.AddPair('prompt', AInfo.Prompt);
  Result.AddPair('resposta', AInfo.Answer);
  if AInfo.Thinking.Trim <> '' then
    Result.AddPair('pensamento', AInfo.Thinking);
  Result.AddPair('modelo', AInfo.Model);
  if AInfo.SessionId <> '' then
    Result.AddPair('session_id', AInfo.SessionId);
  Result.AddPair('tempo_ms', TJSONNumber.Create(AInfo.DurationMs));

  LTokensJson := TJSONObject.Create;
  Result.AddPair('tokens', LTokensJson);
  LTokensJson.AddPair('prompt', TJSONNumber.Create(AInfo.PromptTokens));
  LTokensJson.AddPair('completion', TJSONNumber.Create(AInfo.CompletionTokens));
  LTokensJson.AddPair('total', TJSONNumber.Create(AInfo.TotalTokens));
end;

function TTokensTokenIAHttpServer.ExecutePromptInternal(const ACfg: TTokensTokenHttpRuntimeConfig;
  const ARemoteIP, APrompt, ASessionId, ACustomPromptSystem: string;
  const AArticles: TArray<TTokensTokenKnowledgeArticle>;
  AHasArticlesField: Boolean;
  const AClientHistory: TArray<TTokensTokenLLMMessage>): TTokensTokenHttpExchangeInfo;
var
  LStopwatch: TStopwatch;
  LLLM: TTokensTokenLLMClient;
  LFBAgent: TTokensTokenFirebirdAIAgent;
  LSavedMsgs: TArray<TTokensTokenLLMMessage>;
  LAgentState: TTokensTokenAgentSessionState;
  LSavedArticles, LMirroredArticles, LEffectiveArticles: TArray<TTokensTokenKnowledgeArticle>;
  LSavedPromptSys, LMirroredPromptSys, LEffectivePromptSys, LCombinedRules, LDbSchemaSig: string;
  LMsg: TTokensTokenLLMMessage;
  LAIResp: TTokensTokenLLMResponse;
  LFoundSession: Boolean;
  I: Integer;
begin
  Result := Default(TTokensTokenHttpExchangeInfo);
  Result.RemoteIP := ARemoteIP;
  Result.Prompt := APrompt;
  Result.SessionId := ASessionId;
  Result.Model := ACfg.LLMModel;

  if (not FClosing) and Assigned(FOnRequestStart) then
    FOnRequestStart(ARemoteIP, APrompt);

  if ACfg.UseFirebird then
    LDbSchemaSig := BuildFBSchemaSignature(ACfg.FirebirdConfig)
  else
    LDbSchemaSig := '';

  LStopwatch := TStopwatch.StartNew;
  try
    LLLM := TTokensTokenLLMClient.Create(ACfg.LLMApiKey, ACfg.LLMModel, ACfg.LLMBaseURL);
    try
      LLLM.ConnectionTimeout := 120000;
      LLLM.SendTimeout := 300000;
      LLLM.ResponseTimeout := 600000;

      LoadSession(ASessionId, LDbSchemaSig, LSavedMsgs, LAgentState,
        LSavedPromptSys, LSavedArticles, LFoundSession);

      // Reidratação transparente caso o Exe tenha sido reiniciado ou o usuário tenha
      // reaberto uma conversa antiga do SQLite Web sem sessão ativa na memória do Delphi
      if (not LFoundSession) and (Length(LSavedMsgs) = 0) and
         (LAgentState.ConversationSummary.Trim = '') and (Length(AClientHistory) > 0) then
      begin
        LSavedMsgs := Copy(AClientHistory, 0, Length(AClientHistory));
        TTokensTokenLLMClient.FoldHistoryDeterministically(
          LSavedMsgs,
          LAgentState.ConversationSummary,
          TOKENSTOKEN_SESSION_MAX_MESSAGES,
          TOKENSTOKEN_SESSION_KEEP_RECENT
        );
        if (not FClosing) and Assigned(FOnDebugLog) then
          FOnDebugLog(ARemoteIP, adkSystem,
            '[API ' + ARemoteIP + '] Sessão reidratada automaticamente via cliente Web',
            Format('SessionId: %s | Mensagens recebidas: %d | Janela ativa: %d | Resumo gerado: %d chars',
              [ASessionId, Length(AClientHistory), Length(LSavedMsgs),
               LAgentState.ConversationSummary.Length]));
      end
      else
        TTokensTokenLLMClient.FoldHistoryDeterministically(
          LSavedMsgs,
          LAgentState.ConversationSummary,
          TOKENSTOKEN_SESSION_MAX_MESSAGES,
          TOKENSTOKEN_SESSION_KEEP_RECENT
        );

      GetMirroredContext(LMirroredPromptSys, LMirroredArticles);
      LLLM.ConversationSummary := LAgentState.ConversationSummary;
      for LMsg in LSavedMsgs do
        LLLM.AddMessage(LMsg);

      if IsLocalLoopbackIP(ARemoteIP) then
      begin
        // Para browser local (localhost / 127.0.0.1), mantém sempre as regras existentes
        // em regras_empresa.json (sem sobrescrever o arquivo) e concatena diretivas visuais
        // enviadas pelo próprio cliente web local (como WEB_CHART_SYSTEM_DIRECTIVE).
        LEffectivePromptSys := LMirroredPromptSys.Trim;
        if ACustomPromptSystem.Trim <> '' then
        begin
          if LEffectivePromptSys = '' then
            LEffectivePromptSys := ACustomPromptSystem.Trim
          else if Pos(ACustomPromptSystem.Trim, LEffectivePromptSys) = 0 then
            LEffectivePromptSys := LEffectivePromptSys + sLineBreak + sLineBreak + ACustomPromptSystem.Trim;
        end
        else if (LEffectivePromptSys = '') and (LSavedPromptSys.Trim <> '') then
          LEffectivePromptSys := LSavedPromptSys.Trim;

        if Length(LMirroredArticles) > 0 then
          LEffectiveArticles := Copy(LMirroredArticles, 0, Length(LMirroredArticles))
        else if AHasArticlesField and (Length(AArticles) > 0) then
          LEffectiveArticles := Copy(AArticles, 0, Length(AArticles))
        else
          LEffectiveArticles := Copy(LSavedArticles, 0, Length(LSavedArticles));
      end
      else
      begin
        if ACustomPromptSystem.Trim <> '' then
          LEffectivePromptSys := ACustomPromptSystem.Trim
        else if LSavedPromptSys.Trim <> '' then
          LEffectivePromptSys := LSavedPromptSys.Trim
        else
          LEffectivePromptSys := LMirroredPromptSys.Trim;

        if AHasArticlesField then
          LEffectiveArticles := Copy(AArticles, 0, Length(AArticles))
        else if Length(LSavedArticles) > 0 then
          LEffectiveArticles := Copy(LSavedArticles, 0, Length(LSavedArticles))
        else
          LEffectiveArticles := Copy(LMirroredArticles, 0, Length(LMirroredArticles));
      end;

      LCombinedRules := ACfg.ExtraBusinessRules.Trim;
      if LEffectivePromptSys <> '' then
      begin
        if LCombinedRules <> '' then
          LCombinedRules := LCombinedRules + sLineBreak + sLineBreak + LEffectivePromptSys
        else
          LCombinedRules := LEffectivePromptSys;
      end;

      if ACfg.UseFirebird then
      begin
        LFBAgent := TTokensTokenFirebirdAIAgent.Create(LLLM, False);
        try
          if ACfg.MaxQueryRows > 0 then
            LFBAgent.MaxQueryRows := ACfg.MaxQueryRows;
          if ACfg.MaxFieldTextLength > 0 then
            LFBAgent.MaxFieldTextLength := ACfg.MaxFieldTextLength;
          LFBAgent.ExtraBusinessRules := LCombinedRules;
          LFBAgent.ConfigureDatabase(ACfg.FirebirdConfig);
          LFBAgent.SetArticles(LEffectiveArticles);
          LFBAgent.ImportSessionState(LAgentState);
          if Assigned(FOnDebugLog) then
          begin
            LFBAgent.OnDebugLog :=
              procedure(AKind: TTokensTokenFBAgentDebugKind; const ATitle, ADetails: string)
              begin
                if (not FClosing) and Assigned(FOnDebugLog) then
                  FOnDebugLog(ARemoteIP, AKind, '[API ' + ARemoteIP + '] ' + ATitle, ADetails);
              end;
          end;

          // IMPORTANTE: Usa AStreamFinalAnswer = True internamente para manter
          // tráfego contínuo SSE com painel.tokens-token.com e eliminar timeouts de 30s do proxy!
          LAIResp := LFBAgent.Ask(
            APrompt,
            True,
            nil,
            nil,
            function: Boolean
            begin
              Result := FClosing;
            end
          );

          if LFBAgent.EngineVersion.Trim <> '' then
            SetDetectedFirebirdVersion(LFBAgent.EngineVersion);

          if ASessionId <> '' then
          begin
            LAgentState := LFBAgent.ExportSessionState;
            SaveSession(ASessionId, LDbSchemaSig, LLLM.GetHistory, LAgentState,
              LEffectivePromptSys, LEffectiveArticles, ACfg);
          end;
        finally
          LFBAgent.Free;
        end;
      end
      else
      begin
        LLLM.SystemPrompt :=
          'Você é um assistente prestativo integrado a um sistema Delphi. ' +
          'Responda sempre em português de forma clara, direta e sem exibir blocos SQL ou erros internos.' +
          sLineBreak + sLineBreak + TTokensTokenLLMClient.BuildCurrentDateContextBlock;
        if LCombinedRules <> '' then
          LLLM.SystemPrompt := LLLM.SystemPrompt + sLineBreak + sLineBreak + LCombinedRules;
        for I := 0 to High(LEffectiveArticles) do
          LLLM.SystemPrompt := LLLM.SystemPrompt + sLineBreak + sLineBreak +
            '[' + LEffectiveArticles[I].Code + '] ' + LEffectiveArticles[I].Title + ':' +
            sLineBreak + LEffectiveArticles[I].Content;

        LAIResp := LLLM.Chat(APrompt, True, nil);
        if ASessionId <> '' then
        begin
          LAgentState.ConversationSummary := LLLM.ConversationSummary;
          SaveSession(ASessionId, '', LLLM.GetHistory, LAgentState,
            LEffectivePromptSys, LEffectiveArticles, ACfg);
        end;
      end;
    finally
      LLLM.Free;
    end;

    LStopwatch.Stop;
    Result.Thinking := LAIResp.ReasoningContent;
    Result.Answer := LAIResp.Content;
    Result.PromptTokens := LAIResp.Usage.PromptTokens;
    Result.CompletionTokens := LAIResp.Usage.CompletionTokens;
    Result.TotalTokens := LAIResp.Usage.TotalTokens;
    Result.DurationMs := LStopwatch.ElapsedMilliseconds;
    Result.Success := True;
  except
    on E: Exception do
    begin
      LStopwatch.Stop;
      Result.DurationMs := LStopwatch.ElapsedMilliseconds;
      Result.Success := False;
      Result.ErrorMessage := E.Message;
    end;
  end;

  if (not FClosing) and Assigned(FOnRequestFinish) then
    FOnRequestFinish(Result);
end;

class function TTokensTokenIAHttpServer.GetLocalIPv4Addresses: TArray<string>;
var
  LList: TIdStackLocalAddressList;
  LResult: TList<string>;
  I: Integer;
  LIP: string;
begin
  LResult := TList<string>.Create;
  try
    TIdStack.IncUsage;
    try
      LList := TIdStackLocalAddressList.Create;
      try
        GStack.GetLocalAddressList(LList);
        for I := 0 to LList.Count - 1 do
        begin
          if LList[I].IPVersion = Id_IPv4 then
          begin
            LIP := LList[I].IPAddress.Trim;
            if (LIP <> '') and (LIP <> '127.0.0.1') and (LResult.IndexOf(LIP) < 0) then
              LResult.Add(LIP);
          end;
        end;
      finally
        LList.Free;
      end;
    finally
      TIdStack.DecUsage;
    end;

    if LResult.Count = 0 then
      LResult.Add('127.0.0.1');

    Result := LResult.ToArray;
  finally
    LResult.Free;
  end;
end;

function TTokensTokenIAHttpServer.GetPrimaryEndpointURL: string;
var
  LIPs: TArray<string>;
  LHost: string;
begin
  if (FBindIP <> '') and (FBindIP <> '0.0.0.0') then
    LHost := FBindIP
  else
  begin
    LIPs := GetLocalIPv4Addresses;
    if Length(LIPs) > 0 then
      LHost := LIPs[0]
    else
      LHost := '127.0.0.1';
  end;

  Result := Format('http://%s:%d/api/prompt', [LHost, FPort]);
end;

function TTokensTokenIAHttpServer.GetFirewallStatus(
  AForceRefresh: Boolean): TTokensTokenFirewallPortCheckResult;
const
  FIREWALL_CACHE_TTL_MS = 15000;
var
  LPort: Word;
  LNeedRefresh: Boolean;
  LFresh: TTokensTokenFirewallPortCheckResult;
begin
  FLock.Enter;
  try
    LPort := FPort;
    LNeedRefresh := AForceRefresh or
      (FLastFirewallCheckTick = 0) or
      (FLastFirewallCheck.Port <> LPort) or
      ((GetTickCount64 - FLastFirewallCheckTick) >= FIREWALL_CACHE_TTL_MS);
    if not LNeedRefresh then
      Exit(FLastFirewallCheck);
  finally
    FLock.Leave;
  end;

  LFresh := CheckInboundPortFirewall(LPort);

  FLock.Enter;
  try
    FLastFirewallCheck := LFresh;
    FLastFirewallCheckTick := GetTickCount64;
    Result := FLastFirewallCheck;
  finally
    FLock.Leave;
  end;
end;

class function TTokensTokenIAHttpServer.CheckInboundPortFirewall(
  APort: Word): TTokensTokenFirewallPortCheckResult;
const
  FW_PROFILE2_DOMAIN  = $0001;
  FW_PROFILE2_PRIVATE = $0002;
  FW_PROFILE2_PUBLIC  = $0004;
  FW_PROFILE2_KNOWN   = FW_PROFILE2_DOMAIN or FW_PROFILE2_PRIVATE or FW_PROFILE2_PUBLIC;

  FW_IP_PROTOCOL_TCP  = 6;
  FW_IP_PROTOCOL_ANY  = 256;

  FW_RULE_DIR_IN      = 1;

  FW_ACTION_BLOCK     = 0;
  FW_ACTION_ALLOW     = 1;

  function ProfilesToText(AMask: Integer): string;
  var
    LParts: TList<string>;
  begin
    LParts := TList<string>.Create;
    try
      if (AMask and FW_PROFILE2_DOMAIN) <> 0 then
        LParts.Add('Domínio');
      if (AMask and FW_PROFILE2_PRIVATE) <> 0 then
        LParts.Add('Privado');
      if (AMask and FW_PROFILE2_PUBLIC) <> 0 then
        LParts.Add('Público');
      if LParts.Count = 0 then
        Result := 'Desconhecido'
      else
        Result := string.Join(', ', LParts.ToArray);
    finally
      LParts.Free;
    end;
  end;

  function ExpandEnvPath(const APath: string): string;
  var
    LNeeded: DWORD;
    LBuf: string;
  begin
    Result := APath.Trim;
    if Result = '' then
      Exit;
    LNeeded := ExpandEnvironmentStrings(PChar(Result), nil, 0);
    if LNeeded > 1 then
    begin
      SetLength(LBuf, LNeeded - 1);
      if ExpandEnvironmentStrings(PChar(Result), PChar(LBuf), LNeeded) > 0 then
        Result := PChar(LBuf);
    end;
  end;

  function DoesPortSpecMatch(AProtocol: Integer; const ALocalPorts: string;
    ATargetPort: Word): Boolean;
  var
    LClean, LToken, LStartStr, LEndStr: string;
    LTokens: TArray<string>;
    LDashPos, LSinglePort, LStartPort, LEndPort: Integer;
  begin
    Result := False;
    LClean := ALocalPorts.Trim;
    if LClean = '*' then
      Exit(True);
    if LClean = '' then
      Exit(AProtocol = FW_IP_PROTOCOL_ANY);

    LTokens := LClean.Split([',']);
    for LToken in LTokens do
    begin
      if LToken.Trim = '' then
        Continue;
      if LToken.Trim = '*' then
        Exit(True);

      LDashPos := Pos('-', LToken);
      if LDashPos > 1 then
      begin
        LStartStr := Trim(Copy(LToken, 1, LDashPos - 1));
        LEndStr := Trim(Copy(LToken, LDashPos + 1, MaxInt));
        if TryStrToInt(LStartStr, LStartPort) and TryStrToInt(LEndStr, LEndPort) and
           (ATargetPort >= LStartPort) and (ATargetPort <= LEndPort) then
          Exit(True);
      end
      else
      begin
        if TryStrToInt(LToken.Trim, LSinglePort) and (ATargetPort = LSinglePort) then
          Exit(True);
      end;
    end;
  end;

  function TryReadAppPackageId(const ARule: OleVariant): string;
  begin
    try
      Result := Trim(VarToStr(ARule.LocalAppPackageId));
    except
      Result := '';
    end;
  end;

  procedure AddUniqueItem(AList: TList<string>; const AValue: string; AMaxItems: Integer = 5);
  begin
    if (AValue <> '') and (AList.Count < AMaxItems) and (AList.IndexOf(AValue) < 0) then
      AList.Add(AValue);
  end;

var
  LCoInitHr: HRESULT;
  LNeedUninit: Boolean;
  LPolicy, LRules, LRuleVar: OleVariant;
  LEnumUnk: IUnknown;
  LEnum: IEnumVARIANT;
  LFetched: LongWord;
  LCurrentProfiles, LEnabledProfiles, LDefaultAllowProfiles: Integer;
  LAllowedPortProfiles, LBlockedProfiles, LEffectiveOpenProfiles, LMissingProfiles: Integer;
  LProfileBit, LProtocol, LRuleProfiles, LAction: Integer;
  LLocalPorts, LAppName, LRuleName, LCurrentExePath: string;
  LPortRuleList, LExeRuleList, LBlockRuleList: TList<string>;
begin
  Result := Default(TTokensTokenFirewallPortCheckResult);
  Result.Port := APort;
  Result.IsOpen := False;
  Result.StatusKind := fwsCheckError;

  if APort = 0 then
  begin
    Result.Summary := 'Porta inválida (0)';
    Result.Details := 'Informe uma porta TCP válida entre 1 e 65535.';
    Exit;
  end;

  LCurrentExePath := ExpandEnvPath(ParamStr(0));
  LPortRuleList := TList<string>.Create;
  LExeRuleList := TList<string>.Create;
  LBlockRuleList := TList<string>.Create;
  try
    LCoInitHr := CoInitializeEx(nil, COINIT_APARTMENTTHREADED);
    LNeedUninit := (LCoInitHr = S_OK) or (LCoInitHr = S_FALSE);
    try
      try
        LPolicy := CreateOleObject('HNetCfg.FwPolicy2');
        LCurrentProfiles := Integer(Int64(LPolicy.CurrentProfileTypes) and FW_PROFILE2_KNOWN);
        if LCurrentProfiles = 0 then
          LCurrentProfiles := FW_PROFILE2_KNOWN;

        Result.ActiveProfilesText := ProfilesToText(LCurrentProfiles);
        LEnabledProfiles := 0;
        LDefaultAllowProfiles := 0;

        for LProfileBit in [FW_PROFILE2_DOMAIN, FW_PROFILE2_PRIVATE, FW_PROFILE2_PUBLIC] do
        begin
          if (LCurrentProfiles and LProfileBit) <> 0 then
          begin
            if Boolean(LPolicy.FirewallEnabled[LProfileBit]) then
            begin
              LEnabledProfiles := LEnabledProfiles or LProfileBit;
              if Integer(LPolicy.DefaultInboundAction[LProfileBit]) = FW_ACTION_ALLOW then
                LDefaultAllowProfiles := LDefaultAllowProfiles or LProfileBit;
            end;
          end;
        end;

        if LEnabledProfiles = 0 then
        begin
          Result.IsOpen := True;
          Result.StatusKind := fwsFirewallDisabled;
          Result.Summary := Format('Firewall desativado (%s)', [Result.ActiveProfilesText]);
          Result.Details := Format(
            'O Firewall do Windows está desativado no(s) perfil(is) ativo(s) (%s). ' +
            'A porta TCP %d está acessível sem restrição por nome do executável.',
            [Result.ActiveProfilesText, APort]);
          Exit;
        end;

        LAllowedPortProfiles := 0;
        LBlockedProfiles := 0;

        LRules := LPolicy.Rules;
        LEnumUnk := IUnknown(LRules._NewEnum);
        if Supports(LEnumUnk, IEnumVARIANT, LEnum) then
        begin
          LRuleVar := Unassigned;
          while (LEnum.Next(1, LRuleVar, LFetched) = S_OK) and (LFetched = 1) do
          begin
            try
              if not Boolean(LRuleVar.Enabled) then
                Continue;
              if Integer(LRuleVar.Direction) <> FW_RULE_DIR_IN then
                Continue;

              LProtocol := Integer(Int64(LRuleVar.Protocol));
              if (LProtocol <> FW_IP_PROTOCOL_TCP) and (LProtocol <> FW_IP_PROTOCOL_ANY) then
                Continue;

              LRuleProfiles := Integer(Int64(LRuleVar.Profiles) and LEnabledProfiles);
              if LRuleProfiles = 0 then
                Continue;

              LLocalPorts := Trim(VarToStr(LRuleVar.LocalPorts));
              if not DoesPortSpecMatch(LProtocol, LLocalPorts, APort) then
                Continue;

              if Trim(VarToStr(LRuleVar.ServiceName)) <> '' then
                Continue;
              if TryReadAppPackageId(LRuleVar) <> '' then
                Continue;

              LAppName := Trim(VarToStr(LRuleVar.ApplicationName));
              LAction := Integer(LRuleVar.Action);
              LRuleName := Trim(VarToStr(LRuleVar.Name));
              if LRuleName = '' then
                LRuleName := '(Sem nome)';

              if LAppName = '' then
              begin
                // Regra pura de porta (sem vínculo com nome/caminho de .exe)
                if LAction = FW_ACTION_ALLOW then
                begin
                  LAllowedPortProfiles := LAllowedPortProfiles or LRuleProfiles;
                  AddUniqueItem(LPortRuleList, LRuleName);
                end
                else if LAction = FW_ACTION_BLOCK then
                begin
                  LBlockedProfiles := LBlockedProfiles or LRuleProfiles;
                  AddUniqueItem(LBlockRuleList, LRuleName);
                end;
              end
              else
              begin
                // Regra restrita a um .exe específico
                if LAction = FW_ACTION_ALLOW then
                begin
                  AddUniqueItem(LExeRuleList,
                    Format('%s (%s)', [LRuleName, ExtractFileName(ExpandEnvPath(LAppName))]));
                end
                else if (LAction = FW_ACTION_BLOCK) and
                        (LCurrentExePath <> '') and
                        SameText(ExpandEnvPath(LAppName), LCurrentExePath) then
                begin
                  LBlockedProfiles := LBlockedProfiles or LRuleProfiles;
                  AddUniqueItem(LBlockRuleList,
                    Format('%s (bloqueio no EXE %s)', [LRuleName, ExtractFileName(LCurrentExePath)]));
                end;
              end;
            finally
              LRuleVar := Unassigned;
            end;
          end;
        end;

        Result.MatchedPortRules := string.Join(', ', LPortRuleList.ToArray);
        Result.ExeRestrictedRules := string.Join(', ', LExeRuleList.ToArray);

        LEffectiveOpenProfiles :=
          ((LAllowedPortProfiles or LDefaultAllowProfiles) and (not LBlockedProfiles)) and LEnabledProfiles;

        if LEffectiveOpenProfiles = LEnabledProfiles then
        begin
          Result.IsOpen := True;
          Result.StatusKind := fwsOpen;
          Result.Summary := Format('Porta TCP %d aberta no Firewall (%s)',
            [APort, ProfilesToText(LEnabledProfiles)]);
          if Result.MatchedPortRules <> '' then
            Result.Details := Format(
              'Porta TCP %d liberada para entrada no Firewall do Windows sem restrição por nome do .exe | ' +
              'Perfil(is) ativo(s): %s | Regra(s) de porta: %s',
              [APort, ProfilesToText(LEnabledProfiles), Result.MatchedPortRules])
          else
            Result.Details := Format(
              'Porta TCP %d permitida pela política padrão de entrada no(s) perfil(is) ativo(s): %s.',
              [APort, ProfilesToText(LEnabledProfiles)]);
        end
        else
        begin
          Result.IsOpen := False;
          LMissingProfiles := LEnabledProfiles and (not LEffectiveOpenProfiles);

          if (LBlockedProfiles and LEnabledProfiles) <> 0 then
          begin
            Result.StatusKind := fwsBlockedByRule;
            Result.Summary := Format('Porta TCP %d bloqueada por regra no Firewall (%s)',
              [APort, ProfilesToText(LBlockedProfiles and LEnabledProfiles)]);
            Result.Details := Format(
              'Há regra de BLOQUEIO ativa no Firewall do Windows afetando a porta TCP %d no(s) perfil(is) %s ' +
              '(Regra(s): %s). Nenhuma alteração foi feita automaticamente — ajuste manualmente no Firewall ' +
              'usando regra de Porta (sem restrição por nome de .exe).',
              [APort, ProfilesToText(LBlockedProfiles and LEnabledProfiles),
               string.Join(', ', LBlockRuleList.ToArray)]);
          end
          else if LExeRuleList.Count > 0 then
          begin
            Result.StatusKind := fwsRestrictedToExe;
            Result.Summary := Format('Porta TCP %d restrita a EXE no Firewall (sem regra de porta)',
              [APort]);
            Result.Details := Format(
              'A porta TCP %d NÃO possui regra geral por porta no(s) perfil(is) %s; foi encontrada apenas ' +
              'regra vinculada a executável: %s. Como o .exe será renomeado por empresa, libere manualmente ' +
              'a porta de entrada TCP %d no Firewall do Windows como Regra de Porta (sem restrição por programa/.exe).',
              [APort, ProfilesToText(LMissingProfiles), Result.ExeRestrictedRules, APort]);
          end
          else
          begin
            Result.StatusKind := fwsClosed;
            Result.Summary := Format('Porta TCP %d NÃO liberada no Firewall (%s)',
              [APort, ProfilesToText(LMissingProfiles)]);
            Result.Details := Format(
              'Nenhuma regra de entrada por porta foi encontrada liberando TCP %d no Firewall do Windows ' +
              'para o(s) perfil(is) ativo(s): %s. Nenhuma regra foi adicionada automaticamente — libere ' +
              'manualmente a porta TCP %d como Regra de Porta (sem restrição por nome de .exe).',
              [APort, ProfilesToText(LMissingProfiles), APort]);
          end;
        end;
      except
        on E: Exception do
        begin
          Result.IsOpen := False;
          Result.StatusKind := fwsCheckError;
          Result.Summary := Format('Não foi possível consultar o Firewall (porta %d)', [APort]);
          Result.Details := 'Falha ao consultar somente-leitura o Firewall do Windows: ' + E.Message;
        end;
      end;
    finally
      LRules := Unassigned;
      LPolicy := Unassigned;
      if LNeedUninit then
        CoUninitialize;
    end;
  finally
    LBlockRuleList.Free;
    LExeRuleList.Free;
    LPortRuleList.Free;
  end;
end;

procedure TTokensTokenIAHttpServer.ApplyCorsHeaders(AResponseInfo: TIdHTTPResponseInfo);
begin
  AResponseInfo.CustomHeaders.Values['Access-Control-Allow-Origin'] := '*';
  AResponseInfo.CustomHeaders.Values['Access-Control-Allow-Methods'] := 'GET, POST, DELETE, OPTIONS';
  AResponseInfo.CustomHeaders.Values['Access-Control-Allow-Headers'] := 'Content-Type, Authorization, X-API-Key';
end;

procedure TTokensTokenIAHttpServer.WriteJSONResponse(AResponseInfo: TIdHTTPResponseInfo;
  AStatusCode: Integer; AJsonObj: TJSONObject);
var
  LBytes: TBytes;
begin
  ApplyCorsHeaders(AResponseInfo);
  LBytes := TEncoding.UTF8.GetBytes(AJsonObj.ToJSON);
  AResponseInfo.ResponseNo := AStatusCode;
  AResponseInfo.ContentType := 'application/json';
  AResponseInfo.CharSet := 'utf-8';
  AResponseInfo.ContentStream := TBytesStream.Create(LBytes);
  AResponseInfo.FreeContentStream := True;
end;

procedure TTokensTokenIAHttpServer.WriteErrorJSON(AResponseInfo: TIdHTTPResponseInfo;
  AStatusCode: Integer; const AMessage: string);
var
  LObj: TJSONObject;
begin
  LObj := TJSONObject.Create;
  try
    LObj.AddPair('ok', TJSONBool.Create(False));
    LObj.AddPair('erro', AMessage);
    WriteJSONResponse(AResponseInfo, AStatusCode, LObj);
  finally
    LObj.Free;
  end;
end;

function TTokensTokenIAHttpServer.CheckServerAuth(ARequestInfo: TIdHTTPRequestInfo;
  const AExpectedToken: string): Boolean;
var
  LAuthHeader, LApiKeyHeader, LToken: string;
begin
  if AExpectedToken.Trim = '' then
    Exit(True);

  LAuthHeader := ARequestInfo.RawHeaders.Values['Authorization'].Trim;
  if LAuthHeader.ToLower.StartsWith('bearer ') then
  begin
    LToken := LAuthHeader.Substring(7).Trim;
    if LToken = AExpectedToken.Trim then
      Exit(True);
  end;

  LApiKeyHeader := ARequestInfo.RawHeaders.Values['X-API-Key'].Trim;
  Result := (LApiKeyHeader = AExpectedToken.Trim);
end;

class function TTokensTokenIAHttpServer.ReadRequestBodyUTF8(
  ARequestInfo: TIdHTTPRequestInfo): string;
var
  LBytes: TBytes;
begin
  Result := '';
  if Assigned(ARequestInfo.PostStream) and (ARequestInfo.PostStream.Size > 0) then
  begin
    SetLength(LBytes, ARequestInfo.PostStream.Size);
    ARequestInfo.PostStream.Position := 0;
    ARequestInfo.PostStream.ReadBuffer(LBytes[0], Length(LBytes));
    Result := TEncoding.UTF8.GetString(LBytes);
  end
  else if ARequestInfo.UnparsedParams <> '' then
    Result := ARequestInfo.UnparsedParams;
end;

class function TTokensTokenIAHttpServer.ExtractQueryParam(const AQueryParams,
  AKey: string): string;
var
  LPairs: TArray<string>;
  LPair, LK, LV, LDecodedPair: string;
  LEqPos: Integer;
begin
  Result := '';
  if AQueryParams.Trim = '' then
    Exit;

  LPairs := AQueryParams.Split(['&']);
  for LPair in LPairs do
  begin
    LEqPos := Pos('=', LPair);
    if LEqPos > 0 then
    begin
      LK := TNetEncoding.URL.Decode(Copy(LPair, 1, LEqPos - 1)).Trim;
      if SameText(LK, AKey) then
      begin
        LV := Copy(LPair, LEqPos + 1, MaxInt);
        Exit(TNetEncoding.URL.Decode(LV));
      end;
    end
    else
    begin
      LDecodedPair := TNetEncoding.URL.Decode(LPair).Trim;
      if SameText(LDecodedPair, AKey) then
        Exit('');
    end;
  end;
end;

class procedure TTokensTokenIAHttpServer.ParsePromptRequest(
  ARequestInfo: TIdHTTPRequestInfo;
  out APrompt, ASessionId, APromptSystem: string;
  out AArticles: TArray<TTokensTokenKnowledgeArticle>;
  out AClientHistory: TArray<TTokensTokenLLMMessage>;
  out AHasPromptSystemField, AHasArticlesField, AClearSession, AAsyncMode: Boolean);
var
  LBody, LContentType, LAsyncParam, LHistRole, LHistContent, LHistQ, LHistA: string;
  LVal, LFieldVal, LArtsVal, LArtItemVal, LHistVal, LHistItemVal: TJSONValue;
  LObj, LArtObj, LHistObj: TJSONObject;
  LArtsArr, LHistArr: TJSONArray;
  LArtList: TList<TTokensTokenKnowledgeArticle>;
  LHistList: TList<TTokensTokenLLMMessage>;
  LArtRec: TTokensTokenKnowledgeArticle;
  I, LHistStart: Integer;

  function TryReadObjStr(ASrcObj: TJSONObject; const AFieldName: string): string;
  var
    LV: TJSONValue;
  begin
    Result := '';
    if ASrcObj = nil then
      Exit;
    LV := ASrcObj.GetValue(AFieldName);
    if (LV <> nil) and not (LV is TJSONNull) then
      Result := LV.Value;
  end;

  function TryReadJsonStr(const AFieldName: string): string;
  begin
    Result := TryReadObjStr(LObj, AFieldName);
  end;

  function TryReadJsonBool(const AFieldName: string): Boolean;
  var
    LRawVal: string;
  begin
    Result := False;
    LFieldVal := LObj.GetValue(AFieldName);
    if (LFieldVal = nil) or (LFieldVal is TJSONNull) then
      Exit;
    if LFieldVal is TJSONTrue then
      Exit(True);
    if LFieldVal is TJSONBool then
      Exit(TJSONBool(LFieldVal).AsBoolean);
    LRawVal := LFieldVal.Value.Trim.ToLower;
    Result := (LRawVal = 'true') or (LRawVal = '1') or (LRawVal = 'sim');
  end;

begin
  APrompt := '';
  ASessionId := '';
  APromptSystem := '';
  SetLength(AArticles, 0);
  SetLength(AClientHistory, 0);
  AHasPromptSystemField := False;
  AHasArticlesField := False;
  AClearSession := False;
  AAsyncMode := False;

  if ARequestInfo.CommandType = hcPOST then
  begin
    LBody := ReadRequestBodyUTF8(ARequestInfo).Trim;
    LContentType := ARequestInfo.ContentType.ToLower;

    if LBody.StartsWith('{') then
    begin
      LVal := TJSONObject.ParseJSONValue(LBody);
      if LVal = nil then
        raise Exception.Create('JSON inválido no corpo da requisição.');
      try
        if not (LVal is TJSONObject) then
          raise Exception.Create('O corpo JSON deve ser um objeto (ex: {"prompt": "..."}).');

        LObj := TJSONObject(LVal);
        APrompt := TryReadJsonStr('prompt');
        if APrompt = '' then
          APrompt := TryReadJsonStr('pergunta');
        if APrompt = '' then
          APrompt := TryReadJsonStr('mensagem');
        if APrompt = '' then
          APrompt := TryReadJsonStr('message');

        ASessionId := TryReadJsonStr('session_id');
        if ASessionId = '' then
          ASessionId := TryReadJsonStr('sessao');

        if (LObj.GetValue('promptsystem') <> nil) or
           (LObj.GetValue('prompt_system') <> nil) or
           (LObj.GetValue('system_prompt') <> nil) then
          AHasPromptSystemField := True;

        APromptSystem := TryReadJsonStr('promptsystem');
        if APromptSystem = '' then
          APromptSystem := TryReadJsonStr('prompt_system');
        if APromptSystem = '' then
          APromptSystem := TryReadJsonStr('system_prompt');

        LArtsVal := LObj.GetValue('artigos');
        if LArtsVal = nil then
          LArtsVal := LObj.GetValue('articles');
        if (LArtsVal <> nil) and (LArtsVal is TJSONArray) then
        begin
          AHasArticlesField := True;
          LArtsArr := TJSONArray(LArtsVal);
          LArtList := TList<TTokensTokenKnowledgeArticle>.Create;
          try
            for I := 0 to LArtsArr.Count - 1 do
            begin
              LArtItemVal := LArtsArr.Items[I];
              if LArtItemVal is TJSONObject then
              begin
                LArtObj := TJSONObject(LArtItemVal);
                LArtRec.Code := TryReadObjStr(LArtObj, 'codigo').Trim.ToUpper;
                if LArtRec.Code = '' then
                  LArtRec.Code := TryReadObjStr(LArtObj, 'code').Trim.ToUpper;
                LArtRec.Title := TryReadObjStr(LArtObj, 'titulo').Trim;
                if LArtRec.Title = '' then
                  LArtRec.Title := LArtRec.Code;
                LArtRec.Summary := TryReadObjStr(LArtObj, 'resumo').Trim;
                LArtRec.LinkedTables := TryReadObjStr(LArtObj, 'tabelas_vinculadas').Trim.ToUpper;
                LArtRec.Content := TryReadObjStr(LArtObj, 'conteudo').Trim;
                if (LArtRec.Code <> '') and (LArtRec.Content <> '') then
                  LArtList.Add(LArtRec);
              end;
            end;
            AArticles := LArtList.ToArray;
          finally
            LArtList.Free;
          end;
        end;

        LHistVal := LObj.GetValue('historico');
        if LHistVal = nil then
          LHistVal := LObj.GetValue('history');
        if LHistVal = nil then
          LHistVal := LObj.GetValue('mensagens_anteriores');
        if (LHistVal <> nil) and (LHistVal is TJSONArray) then
        begin
          LHistArr := TJSONArray(LHistVal);
          LHistList := TList<TTokensTokenLLMMessage>.Create;
          try
            LHistStart := 0;
            if LHistArr.Count > 80 then
              LHistStart := LHistArr.Count - 80;
            for I := LHistStart to LHistArr.Count - 1 do
            begin
              LHistItemVal := LHistArr.Items[I];
              if not (LHistItemVal is TJSONObject) then
                Continue;
              LHistObj := TJSONObject(LHistItemVal);
              LHistRole := TryReadObjStr(LHistObj, 'role').Trim.ToLower;
              if LHistRole <> '' then
              begin
                LHistContent := TryReadObjStr(LHistObj, 'content');
                if LHistContent = '' then
                  LHistContent := TryReadObjStr(LHistObj, 'text');
                if (LHistRole = 'user') and (LHistContent.Trim <> '') then
                  LHistList.Add(TTokensTokenLLMMessage.UserMsg(LHistContent))
                else if (LHistRole = 'assistant') and (LHistContent.Trim <> '') then
                  LHistList.Add(TTokensTokenLLMMessage.AssistantMsg(LHistContent));
              end
              else
              begin
                LHistQ := TryReadObjStr(LHistObj, 'pergunta');
                LHistA := TryReadObjStr(LHistObj, 'resposta');
                if LHistQ.Trim <> '' then
                  LHistList.Add(TTokensTokenLLMMessage.UserMsg(LHistQ));
                if LHistA.Trim <> '' then
                  LHistList.Add(TTokensTokenLLMMessage.AssistantMsg(LHistA));
              end;
            end;
            AClientHistory := LHistList.ToArray;
          finally
            LHistList.Free;
          end;
        end;

        AClearSession := TryReadJsonBool('clear_session') or TryReadJsonBool('limpar_sessao');
        AAsyncMode := TryReadJsonBool('async') or TryReadJsonBool('assincrono');
      finally
        LVal.Free;
      end;
    end
    else if LContentType.Contains('application/x-www-form-urlencoded') then
    begin
      APrompt := ExtractQueryParam(LBody, 'prompt');
      if APrompt = '' then
        APrompt := ExtractQueryParam(LBody, 'pergunta');
      ASessionId := ExtractQueryParam(LBody, 'session_id');
    end
    else
      APrompt := LBody;
  end;

  if APrompt = '' then
  begin
    APrompt := ExtractQueryParam(ARequestInfo.QueryParams, 'prompt');
    if APrompt = '' then
      APrompt := ExtractQueryParam(ARequestInfo.QueryParams, 'pergunta');
  end;
  if ASessionId = '' then
    ASessionId := ExtractQueryParam(ARequestInfo.QueryParams, 'session_id');

  LAsyncParam := ExtractQueryParam(ARequestInfo.QueryParams, 'async').ToLower;
  if (LAsyncParam = '1') or (LAsyncParam = 'true') then
    AAsyncMode := True;
end;

procedure TTokensTokenIAHttpServer.HandleHttpCommand(AContext: TIdContext;
  ARequestInfo: TIdHTTPRequestInfo; AResponseInfo: TIdHTTPResponseInfo);
var
  LDoc, LPrompt, LSessionId, LPromptSystem, LRemoteIP, LJobId, LMirroredPrompt: string;
  LArticles, LMirroredArts: TArray<TTokensTokenKnowledgeArticle>;
  LClientHistory: TArray<TTokensTokenLLMMessage>;
  LHasPromptSystemField, LHasArticlesField, LClearSession, LAsyncMode: Boolean;
  LCfg: TTokensTokenHttpRuntimeConfig;
  LFwStatus: TTokensTokenFirewallPortCheckResult;
  LRespJson: TJSONObject;
  LExchange: TTokensTokenHttpExchangeInfo;
  LJobHttpCode: Integer;
begin
  if Assigned(AContext.Connection) and Assigned(AContext.Connection.IOHandler) then
    AContext.Connection.IOHandler.ReadTimeout := 600000;

  // Suporte a preflight CORS (OPTIONS)
  if ARequestInfo.CommandType = hcOPTION then
  begin
    ApplyCorsHeaders(AResponseInfo);
    AResponseInfo.ResponseNo := 204;
    Exit;
  end;

  LCfg := GetSnapshotConfig;
  if not CheckServerAuth(ARequestInfo, LCfg.ServerAuthToken) then
  begin
    WriteErrorJSON(AResponseInfo, 401, 'Não autorizado.');
    Exit;
  end;

  LDoc := ARequestInfo.Document.Trim.ToLower;
  while (LDoc.Length > 1) and LDoc.EndsWith('/') do
    LDoc := LDoc.Substring(0, LDoc.Length - 1);

  // Endpoints de status / health-check
  if (ARequestInfo.CommandType = hcGET) and
     ((LDoc = '/') or (LDoc = '/health') or (LDoc = '/api/status') or (LDoc = '/status')) then
  begin
    GetMirroredContext(LMirroredPrompt, LMirroredArts);
    LFwStatus := GetFirewallStatus(False);
    LRespJson := TJSONObject.Create;
    try
      LRespJson.AddPair('ok', TJSONBool.Create(True));
      LRespJson.AddPair('servico', 'TokensToken Integra IA');
      LRespJson.AddPair('executavel', ExtractFileName(ParamStr(0)));
      LRespJson.AddPair('porta_http', TJSONNumber.Create(FPort));
      LRespJson.AddPair('firewall_porta_aberta', TJSONBool.Create(LFwStatus.IsOpen));
      LRespJson.AddPair('firewall_resumo', LFwStatus.Summary);
      LRespJson.AddPair('modelo', LCfg.LLMModel);
      LRespJson.AddPair('banco_ativo', TJSONBool.Create(LCfg.UseFirebird));
      LRespJson.AddPair('banco_tipo',
        TTokensTokenFirebirdAIAgent.DbDriverToDisplayName(LCfg.FirebirdConfig.Driver));
      LRespJson.AddPair('banco_versao', ResolveDetectedFirebirdVersion(LCfg));
      LRespJson.AddPair('firebird_ativo',
        TJSONBool.Create(LCfg.UseFirebird and (LCfg.FirebirdConfig.Driver = dbdFirebird)));
      if LCfg.FirebirdConfig.Driver = dbdFirebird then
        LRespJson.AddPair('firebird_versao', ResolveDetectedFirebirdVersion(LCfg))
      else
        LRespJson.AddPair('firebird_versao', '');
      LRespJson.AddPair('mysql_ativo',
        TJSONBool.Create(LCfg.UseFirebird and (LCfg.FirebirdConfig.Driver = dbdMySQL)));
      if LCfg.FirebirdConfig.Driver = dbdMySQL then
        LRespJson.AddPair('mysql_versao', ResolveDetectedFirebirdVersion(LCfg))
      else
        LRespJson.AddPair('mysql_versao', '');
      LRespJson.AddPair('postgresql_ativo',
        TJSONBool.Create(LCfg.UseFirebird and (LCfg.FirebirdConfig.Driver = dbdPostgreSQL)));
      if LCfg.FirebirdConfig.Driver = dbdPostgreSQL then
        LRespJson.AddPair('postgresql_versao', ResolveDetectedFirebirdVersion(LCfg))
      else
        LRespJson.AddPair('postgresql_versao', '');
      LRespJson.AddPair('sqlserver_ativo',
        TJSONBool.Create(LCfg.UseFirebird and (LCfg.FirebirdConfig.Driver = dbdSQLServer)));
      if LCfg.FirebirdConfig.Driver = dbdSQLServer then
        LRespJson.AddPair('sqlserver_versao', ResolveDetectedFirebirdVersion(LCfg))
      else
        LRespJson.AddPair('sqlserver_versao', '');
      LRespJson.AddPair('artigos_suportados', TJSONBool.Create(True));
      LRespJson.AddPair('sync_suportado', TJSONBool.Create(True));
      LRespJson.AddPair('compactacao_inteligente', TJSONBool.Create(True));
      LRespJson.AddPair('reidratacao_historico', TJSONBool.Create(True));
      LRespJson.AddPair('regras_espelhadas',
        TJSONBool.Create((LMirroredPrompt.Trim <> '') or (Length(LMirroredArts) > 0)));
      LRespJson.AddPair('artigos_espelhados', TJSONNumber.Create(Length(LMirroredArts)));
      LRespJson.AddPair('endpoint_prompt', '/api/prompt');
      LRespJson.AddPair('endpoint_sync', '/api/sync');
      LRespJson.AddPair('endpoint_job', '/api/job?job_id=...');
      WriteJSONResponse(AResponseInfo, 200, LRespJson);
    finally
      LRespJson.Free;
    end;
    Exit;
  end;

  // Sincronização silenciosa de promptsystem e artigos da Web para o Exe Delphi
  if (LDoc = '/api/sync') or (LDoc = '/sync') then
  begin
    if ARequestInfo.CommandType <> hcPOST then
    begin
      WriteErrorJSON(AResponseInfo, 405, 'Método HTTP não permitido. Use POST.');
      Exit;
    end;

    LRemoteIP := ARequestInfo.RemoteIP;
    try
      ParsePromptRequest(ARequestInfo, LPrompt, LSessionId, LPromptSystem,
        LArticles, LClientHistory, LHasPromptSystemField, LHasArticlesField,
        LClearSession, LAsyncMode);

      UpdateMirroredContext(LRemoteIP, LPromptSystem, LHasPromptSystemField,
        LArticles, LHasArticlesField);
      GetMirroredContext(LMirroredPrompt, LMirroredArts);

      LRespJson := TJSONObject.Create;
      try
        LRespJson.AddPair('ok', TJSONBool.Create(True));
        LRespJson.AddPair('sincronizado', TJSONBool.Create(True));
        LRespJson.AddPair('tem_promptsystem', TJSONBool.Create(LMirroredPrompt.Trim <> ''));
        LRespJson.AddPair('artigos', TJSONNumber.Create(Length(LMirroredArts)));
        WriteJSONResponse(AResponseInfo, 200, LRespJson);
      finally
        LRespJson.Free;
      end;
    except
      on E: Exception do
        WriteErrorJSON(AResponseInfo, 400, E.Message);
    end;
    Exit;
  end;

  // Consulta de status de job assíncrono (GET /api/job?job_id=...)
  if (ARequestInfo.CommandType = hcGET) and
     ((LDoc = '/api/job') or (LDoc = '/job') or (LDoc = '/api/prompt/status')) then
  begin
    LJobId := ExtractQueryParam(ARequestInfo.QueryParams, 'job_id');
    if LJobId = '' then
      LJobId := ExtractQueryParam(ARequestInfo.QueryParams, 'id');
    if LJobId.Trim = '' then
    begin
      WriteErrorJSON(AResponseInfo, 400, 'Informe o parâmetro job_id.');
      Exit;
    end;

    LRespJson := TryBuildJobStatusJSON(LJobId, LJobHttpCode);
    if LRespJson = nil then
      WriteErrorJSON(AResponseInfo, 404, 'Job não encontrado.')
    else
    begin
      try
        WriteJSONResponse(AResponseInfo, LJobHttpCode, LRespJson);
      finally
        LRespJson.Free;
      end;
    end;
    Exit;
  end;

  // Limpeza de sessão
  if (ARequestInfo.CommandType = hcDELETE) and
     ((LDoc = '/api/session') or (LDoc = '/session')) then
  begin
    LSessionId := ExtractQueryParam(ARequestInfo.QueryParams, 'session_id');
    DeleteSession(LSessionId);
    LRespJson := TJSONObject.Create;
    try
      LRespJson.AddPair('ok', TJSONBool.Create(True));
      LRespJson.AddPair('mensagem', 'Sessão limpa com sucesso.');
      WriteJSONResponse(AResponseInfo, 200, LRespJson);
    finally
      LRespJson.Free;
    end;
    Exit;
  end;

  // Endpoints de envio de prompt
  if (LDoc = '/api/prompt') or (LDoc = '/api/prompt/async') or
     (LDoc = '/api/ask') or (LDoc = '/api/chat') or
     (LDoc = '/prompt') or (LDoc = '/ask') or (LDoc = '/chat') then
  begin
    if not (ARequestInfo.CommandType in [hcPOST, hcGET]) then
    begin
      WriteErrorJSON(AResponseInfo, 405, 'Método HTTP não permitido. Use POST ou GET.');
      Exit;
    end;

    LRemoteIP := ARequestInfo.RemoteIP;
    try
      ParsePromptRequest(ARequestInfo, LPrompt, LSessionId, LPromptSystem,
        LArticles, LClientHistory, LHasPromptSystemField, LHasArticlesField,
        LClearSession, LAsyncMode);
      if LDoc = '/api/prompt/async' then
        LAsyncMode := True;

      // Espelha automaticamente promptsystem e artigos recebidos da Web para uso local no Exe
      UpdateMirroredContext(LRemoteIP, LPromptSystem, LHasPromptSystemField,
        LArticles, LHasArticlesField);

      LPrompt := LPrompt.Trim;
      if LClearSession and (LSessionId <> '') then
        DeleteSession(LSessionId);

      if LPrompt = '' then
      begin
        WriteErrorJSON(AResponseInfo, 400,
          'Campo "prompt" não informado. Envie JSON: {"prompt": "Sua pergunta aqui"}');
        Exit;
      end;

      if LCfg.LLMApiKey.Trim = '' then
      begin
        WriteErrorJSON(AResponseInfo, 500,
          'API Key da LLM não configurada na aplicação servidora.');
        Exit;
      end;

      // Modo Assíncrono (responde em <5ms para clientes HTTP com timeout fixo de 30s)
      if LAsyncMode then
      begin
        LJobId := CreateAsyncJob(LRemoteIP, LPrompt, LSessionId, LCfg.LLMModel);

        TTask.Run(
          procedure
          var
            LAsyncResult: TTokensTokenHttpExchangeInfo;
          begin
            LAsyncResult := ExecutePromptInternal(LCfg, LRemoteIP, LPrompt, LSessionId,
              LPromptSystem, LArticles, LHasArticlesField, LClientHistory);
            if not FClosing then
              CompleteAsyncJob(LJobId, LAsyncResult);
          end);

        LRespJson := TJSONObject.Create;
        try
          LRespJson.AddPair('ok', TJSONBool.Create(True));
          LRespJson.AddPair('async', TJSONBool.Create(True));
          LRespJson.AddPair('job_id', LJobId);
          LRespJson.AddPair('status', 'processing');
          LRespJson.AddPair('poll_url', '/api/job?job_id=' + LJobId);
          WriteJSONResponse(AResponseInfo, 202, LRespJson);
        finally
          LRespJson.Free;
        end;
        Exit;
      end;

      // Modo Síncrono (com SSE interno contra painel.tokens-token.com)
      LExchange := ExecutePromptInternal(LCfg, LRemoteIP, LPrompt, LSessionId,
        LPromptSystem, LArticles, LHasArticlesField, LClientHistory);
      if LExchange.Success then
      begin
        LRespJson := BuildSuccessJSON(LExchange);
        try
          WriteJSONResponse(AResponseInfo, 200, LRespJson);
        finally
          LRespJson.Free;
        end;
      end
      else
        WriteErrorJSON(AResponseInfo, 500, LExchange.ErrorMessage);
    except
      on E: Exception do
        WriteErrorJSON(AResponseInfo, 500, E.Message);
    end;
    Exit;
  end;

  WriteErrorJSON(AResponseInfo, 404,
    Format('Rota "%s" não encontrada. Use POST /api/prompt com JSON {"prompt": "..."}.',
      [ARequestInfo.Document]));
end;

end.
